//! HTTP(S) and S3 reader. Only `GET` requests are built here: object reads
//! with `Range`, and `ListObjectsV2`.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use reqwest::header::{CONTENT_RANGE, ETAG, HeaderMap, RETRY_AFTER};
use reqwest::{Response, StatusCode};
use url::Url;

use super::creds::CredentialChain;
use super::sigv4::{self, EMPTY_SHA256, SignRequest};
use super::{
    AimdPermit, InflightGuard, ListEntry, ProbeCx, RangeReader, Reservation, StoreOptions,
    SuffixRead,
};
use crate::error::{CoreError, Result};
use crate::redact::scrub;

#[derive(Debug)]
enum Kind {
    S3 {
        bucket: String,
        endpoint: Url,
        region: String,
        path_style: bool,
    },
    Https {
        url: Url,
    },
}

/// Reader for S3-compatible stores and single HTTPS objects.
#[derive(Debug)]
pub struct HttpReader {
    client: reqwest::Client,
    kind: Kind,
    creds: Option<Arc<CredentialChain>>,
    anonymous_fallback: AtomicBool,
}

fn build_client() -> Result<reqwest::Client> {
    crate::location::guard_client(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(60))
            .user_agent(concat!("corecut/", env!("CARGO_PKG_VERSION"))),
    )
    .build()
    .map_err(CoreError::network)
}

impl HttpReader {
    /// Reader for `s3://bucket/...`.
    pub fn s3(bucket: &str, opts: &StoreOptions) -> Result<Self> {
        let chain = CredentialChain::default()
            .with_profile(opts.profile.clone())
            .with_vended(opts.vended.clone());
        let region = opts
            .region
            .clone()
            .or_else(|| chain.region())
            .unwrap_or_else(|| "us-east-1".to_string());
        // The region becomes part of a host name: anything but a region
        // name could send signed requests elsewhere (`evil.example/`).
        if region.is_empty()
            || region.len() > 32
            || !region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(CoreError::InvalidArgument(format!(
                "`{}` is not an AWS region name",
                scrub(&region)
            )));
        }
        let endpoint_str = opts
            .endpoint
            .clone()
            .or_else(|| std::env::var("AWS_ENDPOINT_URL_S3").ok())
            .or_else(|| std::env::var("AWS_ENDPOINT_URL").ok())
            .filter(|s| !s.is_empty());
        let custom = endpoint_str.is_some();
        let endpoint = endpoint_str.unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
        let endpoint =
            Url::parse(&endpoint).map_err(|e| CoreError::InvalidUri(scrub(&e.to_string())))?;
        let host_is_ip_or_local = endpoint.host().is_some_and(|h| match h {
            url::Host::Domain(d) => d == "localhost",
            _ => true,
        });
        let path_style = opts.path_style || bucket.contains('.') || (custom && host_is_ip_or_local);
        Ok(Self {
            client: build_client()?,
            kind: Kind::S3 {
                bucket: bucket.to_string(),
                endpoint,
                region,
                path_style,
            },
            creds: if opts.anonymous {
                None
            } else {
                Some(Arc::new(chain))
            },
            anonymous_fallback: AtomicBool::new(false),
        })
    }

    /// Reader for one HTTPS object; the `key` argument of reads is ignored.
    pub fn https(url: &Url) -> Result<Self> {
        Ok(Self {
            client: build_client()?,
            kind: Kind::Https { url: url.clone() },
            creds: None,
            anonymous_fallback: AtomicBool::new(false),
        })
    }

    /// True when S3 requests went out unsigned because no credentials were found.
    pub fn used_anonymous_fallback(&self) -> bool {
        self.anonymous_fallback.load(Ordering::SeqCst)
    }

    /// URL and the encoded path used for signing.
    fn object_url(&self, key: &str, query: &[(String, String)]) -> (Url, String) {
        match &self.kind {
            Kind::Https { url } => (url.clone(), url.path().to_string()),
            Kind::S3 {
                bucket,
                endpoint,
                path_style,
                ..
            } => {
                let enc_key = sigv4::encode_path(key);
                let (base, path) = if *path_style {
                    let mut p = endpoint.path().trim_end_matches('/').to_string();
                    p.push('/');
                    p.push_str(&sigv4::encode_query(bucket));
                    if !key.is_empty() || query.is_empty() {
                        p.push('/');
                        p.push_str(&enc_key);
                    }
                    (endpoint.clone(), p)
                } else {
                    let mut u = endpoint.clone();
                    let host = format!("{bucket}.{}", endpoint.host_str().unwrap_or_default());
                    let _ = u.set_host(Some(&host));
                    (u, format!("/{enc_key}"))
                };
                let mut u = base;
                u.set_path(&path);
                if query.is_empty() {
                    u.set_query(None);
                } else {
                    let mut q: Vec<(String, String)> = query
                        .iter()
                        .map(|(k, v)| (sigv4::encode_query(k), sigv4::encode_query(v)))
                        .collect();
                    q.sort();
                    let qs = q
                        .iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join("&");
                    u.set_query(Some(&qs));
                }
                (u, path)
            }
        }
    }

    fn display_key(&self, key: &str) -> String {
        match &self.kind {
            Kind::Https { url } => scrub(url.as_str()),
            Kind::S3 { bucket, .. } => format!("s3://{bucket}/{key}"),
        }
    }

    async fn auth_headers(
        &self,
        url: &Url,
        path: &str,
        query: &[(String, String)],
    ) -> Result<Vec<(&'static str, String)>> {
        let (Kind::S3 { region, .. }, Some(chain)) = (&self.kind, &self.creds) else {
            return Ok(Vec::new());
        };
        let Some(creds) = chain.get().await? else {
            self.anonymous_fallback.store(true, Ordering::SeqCst);
            return Ok(Vec::new());
        };
        let host = match url.port() {
            Some(p) => format!("{}:{p}", url.host_str().unwrap_or_default()),
            None => url.host_str().unwrap_or_default().to_string(),
        };
        let signed = sigv4::sign(
            &SignRequest {
                method: "GET",
                host: &host,
                path,
                query,
                headers: &[],
                payload_sha256: EMPTY_SHA256,
                region,
                service: "s3",
                now: chrono::Utc::now(),
            },
            &creds,
        );
        let mut h = vec![
            ("authorization", signed.authorization),
            ("x-amz-date", signed.amz_date),
            ("x-amz-content-sha256", signed.content_sha256),
        ];
        if let Some(t) = signed.security_token {
            h.push(("x-amz-security-token", t));
        }
        Ok(h)
    }

    /// Send a GET with retries, backoff and AIMD feedback. The returned
    /// [`Inflight`] holds the concurrency slot until the body is consumed.
    async fn send(
        &self,
        key: &str,
        query: &[(String, String)],
        headers: &[(&'static str, String)],
        reserve: u64,
        cx: &ProbeCx,
    ) -> Result<Inflight> {
        let mut attempt = 0u32;
        loop {
            cx.check_cancel()?;
            let permit = cx.limiter.acquire(&cx.cancel).await?;
            let reservation = cx.budget.reserve(reserve)?;
            let guard = InflightGuard::new(&cx.telemetry);
            let (url, path) = self.object_url(key, query);
            let mut req = self.client.get(url.clone());
            for (k, v) in self.auth_headers(&url, &path, query).await? {
                req = req.header(k, v);
            }
            for (k, v) in headers {
                req = req.header(*k, v);
            }
            let sent = tokio::select! {
                biased;
                _ = cx.cancel.cancelled() => return Err(CoreError::Cancelled),
                r = req.send() => r,
            };
            let retry_after = match sent {
                Err(e) => {
                    if attempt >= cx.retry.max_retries {
                        return Err(CoreError::network(e));
                    }
                    None
                }
                Ok(resp) => {
                    let st = resp.status();
                    let throttled = st == StatusCode::TOO_MANY_REQUESTS
                        || st == StatusCode::SERVICE_UNAVAILABLE;
                    let transient = throttled || matches!(st.as_u16(), 500 | 502 | 504);
                    if !transient {
                        if st.is_success() {
                            cx.limiter.on_success();
                        }
                        return Ok(Inflight {
                            resp,
                            reservation,
                            _permit: permit,
                            _guard: guard,
                        });
                    }
                    if throttled {
                        cx.limiter.on_throttle();
                        cx.telemetry.add(&cx.telemetry.throttled, 1);
                    }
                    if attempt >= cx.retry.max_retries {
                        return Err(CoreError::http(st.as_u16(), &self.display_key(key)));
                    }
                    parse_retry_after(resp.headers())
                }
            };
            drop((permit, reservation, guard));
            cx.telemetry.add(&cx.telemetry.retries, 1);
            cx.sleep(cx.retry.delay(attempt, retry_after)).await?;
            attempt += 1;
        }
    }

    fn status_error(&self, st: StatusCode, key: &str) -> CoreError {
        let k = self.display_key(key);
        match st.as_u16() {
            404 => CoreError::not_found(&k),
            401 | 403 => CoreError::access_denied(&k),
            412 => CoreError::ObjectChanged(scrub(&k)),
            s => CoreError::http(s, &k),
        }
    }
}

/// An HTTP response together with the resources it occupies.
struct Inflight {
    resp: Response,
    reservation: Reservation,
    _permit: AimdPermit,
    _guard: InflightGuard,
}

/// Outcome of reading a body under a byte limit.
enum Body {
    Complete(Bytes),
    /// The body exceeded the limit; the connection was dropped.
    Overflow,
}

impl Inflight {
    async fn read(self, limit: u64, cx: &ProbeCx) -> Result<Body> {
        let Inflight {
            mut resp,
            reservation,
            _permit,
            _guard,
        } = self;
        let mut buf = BytesMut::new();
        loop {
            let chunk = tokio::select! {
                biased;
                _ = cx.cancel.cancelled() => return Err(CoreError::Cancelled),
                c = resp.chunk() => c.map_err(CoreError::network)?,
            };
            let Some(chunk) = chunk else { break };
            cx.telemetry
                .add(&cx.telemetry.wire_bytes, chunk.len() as u64);
            if (buf.len() + chunk.len()) as u64 > limit {
                // Abort: dropping `resp` closes the connection without draining it.
                reservation.settle(buf.len() as u64 + chunk.len() as u64);
                return Ok(Body::Overflow);
            }
            buf.extend_from_slice(&chunk);
        }
        reservation.settle(buf.len() as u64);
        Ok(Body::Complete(buf.freeze()))
    }
}

fn parse_retry_after(h: &HeaderMap) -> Option<Duration> {
    h.get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

/// `bytes a-b/total` or `bytes */total` → (start, total).
pub fn parse_content_range(v: &str) -> Option<(Option<u64>, Option<u64>)> {
    let rest = v.trim().strip_prefix("bytes")?.trim();
    let (range, total) = rest.split_once('/')?;
    let total = if total.trim() == "*" {
        None
    } else {
        Some(total.trim().parse().ok()?)
    };
    let start = if range.trim() == "*" {
        None
    } else {
        Some(range.split_once('-')?.0.trim().parse().ok()?)
    };
    Some((start, total))
}

fn header_str(h: &HeaderMap, name: reqwest::header::HeaderName) -> Option<String> {
    h.get(name)?.to_str().ok().map(str::to_string)
}

#[async_trait]
impl RangeReader for HttpReader {
    async fn get_suffix(&self, key: &str, n: u64, cx: &ProbeCx) -> Result<SuffixRead> {
        cx.telemetry.add(&cx.telemetry.get, 1);
        let inflight = self
            .send(key, &[], &[("range", format!("bytes=-{n}"))], n, cx)
            .await?;
        let st = inflight.resp.status();
        let headers = inflight.resp.headers().clone();
        let etag = header_str(&headers, ETAG);
        match st {
            StatusCode::PARTIAL_CONTENT => {
                let total = header_str(&headers, CONTENT_RANGE)
                    .and_then(|v| parse_content_range(&v))
                    .and_then(|(_, t)| t)
                    .ok_or_else(|| {
                        CoreError::corrupt(
                            "http",
                            &self.display_key(key),
                            "206 without Content-Range total",
                        )
                    })?;
                match inflight.read(n, cx).await? {
                    Body::Complete(bytes) if (bytes.len() as u64) <= total => Ok(SuffixRead {
                        bytes,
                        total_size: total,
                        etag,
                    }),
                    Body::Complete(_) => Err(CoreError::corrupt(
                        "http",
                        &self.display_key(key),
                        "206 body exceeds Content-Range total",
                    )),
                    Body::Overflow => Err(CoreError::corrupt(
                        "http",
                        &self.display_key(key),
                        "206 body longer than requested",
                    )),
                }
            }
            StatusCode::OK => {
                // The server ignored Range. Accept only if the whole object fits in `n`.
                let cl = inflight.resp.content_length();
                if cl.is_some_and(|c| c > n) {
                    cx.telemetry.range_ignored.store(true, Ordering::SeqCst);
                    drop(inflight);
                    return Err(CoreError::RangeIgnored(self.display_key(key)));
                }
                match inflight.read(n, cx).await? {
                    Body::Complete(bytes) => Ok(SuffixRead {
                        total_size: bytes.len() as u64,
                        bytes,
                        etag,
                    }),
                    Body::Overflow => {
                        cx.telemetry.range_ignored.store(true, Ordering::SeqCst);
                        Err(CoreError::RangeIgnored(self.display_key(key)))
                    }
                }
            }
            StatusCode::RANGE_NOT_SATISFIABLE => {
                let total = header_str(&headers, CONTENT_RANGE)
                    .and_then(|v| parse_content_range(&v))
                    .and_then(|(_, t)| t);
                drop(inflight);
                match total {
                    Some(0) => Ok(SuffixRead {
                        bytes: Bytes::new(),
                        total_size: 0,
                        etag,
                    }),
                    size => Err(CoreError::SuffixUnsupported {
                        key: self.display_key(key),
                        size,
                    }),
                }
            }
            other => Err(self.status_error(other, key)),
        }
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
        if_match: Option<&str>,
        cx: &ProbeCx,
    ) -> Result<Bytes> {
        if range.start >= range.end {
            return Ok(Bytes::new());
        }
        cx.telemetry.add(&cx.telemetry.get, 1);
        let len = range.end - range.start;
        let mut headers = vec![("range", format!("bytes={}-{}", range.start, range.end - 1))];
        if let Some(e) = if_match {
            headers.push(("if-match", e.to_string()));
        }
        let inflight = self.send(key, &[], &headers, len, cx).await?;
        let st = inflight.resp.status();
        match st {
            StatusCode::PARTIAL_CONTENT => match inflight.read(len, cx).await? {
                Body::Complete(b) if b.len() as u64 == len => Ok(b),
                _ => Err(CoreError::corrupt(
                    "http",
                    &self.display_key(key),
                    "short or long range body",
                )),
            },
            StatusCode::OK => {
                let whole = range.start == 0 && inflight.resp.content_length() == Some(len);
                if !whole {
                    cx.telemetry.range_ignored.store(true, Ordering::SeqCst);
                    drop(inflight);
                    return Err(CoreError::RangeIgnored(self.display_key(key)));
                }
                match inflight.read(len, cx).await? {
                    Body::Complete(b) if b.len() as u64 == len => Ok(b),
                    Body::Complete(_) => Err(CoreError::corrupt(
                        "http",
                        &self.display_key(key),
                        "short 200 range body",
                    )),
                    Body::Overflow => Err(CoreError::RangeIgnored(self.display_key(key))),
                }
            }
            other => {
                drop(inflight);
                Err(self.status_error(other, key))
            }
        }
    }

    async fn list_prefix(&self, prefix: &str, cx: &ProbeCx) -> Result<Vec<ListEntry>> {
        if matches!(self.kind, Kind::Https { .. }) {
            return Err(CoreError::Unsupported(
                "listing is not available over plain HTTPS".into(),
            ));
        }
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        let mut seen_tokens: std::collections::HashSet<String> = std::collections::HashSet::new();
        loop {
            cx.telemetry.add(&cx.telemetry.list, 1);
            let mut q = vec![
                ("list-type".to_string(), "2".to_string()),
                ("prefix".to_string(), prefix.to_string()),
            ];
            if let Some(t) = &token {
                q.push(("continuation-token".to_string(), t.clone()));
            }
            let inflight = self.send("", &q, &[], 0, cx).await?;
            let st = inflight.resp.status();
            if !st.is_success() {
                drop(inflight);
                return Err(self.status_error(st, prefix));
            }
            let body = match inflight.read(64 << 20, cx).await? {
                Body::Complete(b) => b,
                Body::Overflow => {
                    return Err(CoreError::corrupt("s3", prefix, "listing page too large"));
                }
            };
            let page = parse_list_page(&String::from_utf8_lossy(&body));
            out.extend(page.entries);
            match (page.truncated, page.next_token) {
                (true, Some(t)) if !t.is_empty() && seen_tokens.insert(t.clone()) => {
                    token = Some(t);
                }
                (true, Some(_)) => {
                    return Err(CoreError::corrupt(
                        "s3",
                        prefix,
                        "repeated pagination continuation token",
                    ));
                }
                _ => break,
            }
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }
}

/// One parsed `ListObjectsV2` page.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ListPage {
    pub entries: Vec<ListEntry>,
    pub truncated: bool,
    pub next_token: Option<String>,
}

fn xml_unescape(s: &str) -> String {
    if !s.contains('&') {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        let tail = &rest[i..];
        let Some(end) = tail.find(';') else {
            out.push_str(tail);
            return out;
        };
        let ent = &tail[1..end];
        let ch = match ent {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ if ent.starts_with("#x") => u32::from_str_radix(&ent[2..], 16)
                .ok()
                .and_then(char::from_u32),
            _ if ent.starts_with('#') => ent[1..].parse().ok().and_then(char::from_u32),
            _ => None,
        };
        match ch {
            Some(c) => out.push(c),
            None => out.push_str(&tail[..=end]),
        }
        rest = &tail[end + 1..];
    }
    out.push_str(rest);
    out
}

fn tag<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let s = xml.find(&open)? + open.len();
    let e = xml[s..].find(&close)? + s;
    Some(&xml[s..e])
}

/// Parse a `ListObjectsV2` XML response.
pub fn parse_list_page(xml: &str) -> ListPage {
    let mut page = ListPage {
        truncated: tag(xml, "IsTruncated").is_some_and(|v| v.trim() == "true"),
        next_token: tag(xml, "NextContinuationToken").map(xml_unescape),
        ..ListPage::default()
    };
    let mut rest = xml;
    while let Some(s) = rest.find("<Contents>") {
        let body_start = s + "<Contents>".len();
        let Some(e) = rest[body_start..].find("</Contents>") else {
            break;
        };
        let block = &rest[body_start..body_start + e];
        if let Some(key) = tag(block, "Key") {
            page.entries.push(ListEntry {
                key: xml_unescape(key),
                size: tag(block, "Size")
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0),
                mtime_ms: tag(block, "LastModified")
                    .and_then(|v| chrono::DateTime::parse_from_rfc3339(v.trim()).ok())
                    .map(|d| d.timestamp_millis()),
                etag: tag(block, "ETag").map(xml_unescape),
            });
        }
        rest = &rest[body_start + e..];
    }
    page
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_range_forms() {
        assert_eq!(
            parse_content_range("bytes 10-19/20"),
            Some((Some(10), Some(20)))
        );
        assert_eq!(parse_content_range("bytes */0"), Some((None, Some(0))));
        assert_eq!(parse_content_range("bytes 0-9/*"), Some((Some(0), None)));
        assert_eq!(parse_content_range("items 0-9/10"), None);
    }

    #[test]
    fn list_page_parsing() {
        let xml = r#"<?xml version="1.0"?><ListBucketResult><IsTruncated>true</IsTruncated>
<Contents><Key>t/a&amp;b.parquet</Key><LastModified>2026-01-02T03:04:05.000Z</LastModified><ETag>&quot;abc&quot;</ETag><Size>42</Size></Contents>
<Contents><Key>t/c</Key><Size>0</Size></Contents>
<NextContinuationToken>tok/=</NextContinuationToken></ListBucketResult>"#;
        let p = parse_list_page(xml);
        assert!(p.truncated);
        assert_eq!(p.next_token.as_deref(), Some("tok/="));
        assert_eq!(p.entries.len(), 2);
        assert_eq!(p.entries[0].key, "t/a&b.parquet");
        assert_eq!(p.entries[0].size, 42);
        assert_eq!(p.entries[0].etag.as_deref(), Some("\"abc\""));
        assert!(p.entries[0].mtime_ms.is_some());
    }

    #[test]
    fn s3_urls() {
        let opts = StoreOptions {
            endpoint: Some("http://127.0.0.1:9000".into()),
            anonymous: true,
            ..StoreOptions::default()
        };
        let r = HttpReader::s3("bkt", &opts).unwrap();
        let (u, p) = r.object_url("a b/c.parquet", &[]);
        assert_eq!(u.as_str(), "http://127.0.0.1:9000/bkt/a%20b/c.parquet");
        assert_eq!(p, "/bkt/a%20b/c.parquet");
        let (u, _) = r.object_url(
            "",
            &[
                ("prefix".into(), "a/".into()),
                ("list-type".into(), "2".into()),
            ],
        );
        assert_eq!(
            u.as_str(),
            "http://127.0.0.1:9000/bkt?list-type=2&prefix=a%2F"
        );

        let r = HttpReader::s3(
            "bkt",
            &StoreOptions {
                region: Some("eu-west-1".into()),
                anonymous: true,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        let (u, p) = r.object_url("k", &[]);
        assert_eq!(u.as_str(), "https://bkt.s3.eu-west-1.amazonaws.com/k");
        assert_eq!(p, "/k");
    }
}
