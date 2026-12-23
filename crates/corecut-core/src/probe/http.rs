//! HTTP(S), S3 and Hugging Face reader. Only `GET` requests are built here:
//! object reads with `Range`, and listings.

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
    /// Files of a dataset repository. Its token goes to `endpoint` only:
    /// the store files are redirected to gets a signed address instead.
    Hf {
        endpoint: Url,
        repo: String,
        revision: String,
        token: Option<String>,
    },
}

/// Where Hugging Face repositories are.
const HF_ENDPOINT: &str = "https://huggingface.co";
/// Redirects followed for one Hugging Face file.
const MAX_REDIRECTS: u32 = 4;

/// Reader for S3-compatible stores, Hugging Face datasets and single HTTPS
/// objects.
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
        let endpoint = crate::location::parse_endpoint(&endpoint)?;
        if !crate::location::is_bucket_name(bucket) {
            return Err(CoreError::InvalidUri(format!(
                "`{}` is not an S3 bucket name",
                scrub(bucket)
            )));
        }
        let host_is_ip_or_local = endpoint.host().is_some_and(|h| match h {
            url::Host::Domain(d) => d == "localhost",
            _ => true,
        });
        // Dots break the TLS wildcard; capitals and `_` are not host names.
        let not_a_label =
            bucket.contains(['.', '_']) || bucket.contains(|c: char| c.is_ascii_uppercase());
        let path_style = opts.path_style || not_a_label || (custom && host_is_ip_or_local);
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

    /// Reader for the files of a Hugging Face dataset repository. `HF_TOKEN`
    /// opens private and gated ones.
    pub fn hugging_face(repo: &str, revision: &str) -> Result<Self> {
        let token = std::env::var("HF_TOKEN")
            .ok()
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        Self::hugging_face_at(HF_ENDPOINT, repo, revision, token)
    }

    /// [`Self::hugging_face`] on another server (tests).
    #[doc(hidden)]
    pub fn hugging_face_at(
        endpoint: &str,
        repo: &str,
        revision: &str,
        token: Option<String>,
    ) -> Result<Self> {
        Ok(Self {
            client: build_client()?,
            kind: Kind::Hf {
                endpoint: crate::location::parse_endpoint(endpoint)?,
                repo: repo.to_string(),
                revision: revision.to_string(),
                token,
            },
            creds: None,
            anonymous_fallback: AtomicBool::new(false),
        })
    }

    /// True when S3 requests went out unsigned because no credentials were found.
    pub fn used_anonymous_fallback(&self) -> bool {
        self.anonymous_fallback.load(Ordering::SeqCst)
    }

    /// URL and the encoded path used for signing.
    fn object_url(&self, key: &str, query: &[(String, String)]) -> Result<(Url, String)> {
        match &self.kind {
            Kind::Https { url } => Ok((url.clone(), url.path().to_string())),
            Kind::Hf {
                endpoint,
                repo,
                revision,
                ..
            } => {
                let mut u = endpoint.clone();
                let path = format!(
                    "/datasets/{repo}/resolve/{}/{}",
                    sigv4::encode_query(revision),
                    sigv4::encode_path(key)
                );
                u.set_path(&path);
                Ok((u, path))
            }
            Kind::S3 {
                bucket,
                endpoint,
                path_style,
                ..
            } => {
                let enc_key = sigv4::encode_path(key);
                let endpoint_host = endpoint.host_str().unwrap_or_default();
                let mut host = endpoint_host.to_string();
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
                    host = format!("{bucket}.{endpoint_host}");
                    u.set_host(Some(&host))
                        .map_err(|e| CoreError::InvalidUri(format!("{}: {e}", scrub(&host))))?;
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
                // Nothing is signed for, or sent to, any other host.
                if u.host_str() != Some(host.as_str()) {
                    return Err(CoreError::InvalidUri(format!(
                        "bucket `{}` does not belong to {}",
                        scrub(bucket),
                        scrub(endpoint_host)
                    )));
                }
                Ok((u, path))
            }
        }
    }

    /// What a server that asks for a pause is waiting for.
    fn throttled(&self, e: CoreError, after: Option<Duration>) -> CoreError {
        let CoreError::Http { status, key } = e else {
            return e;
        };
        let wait = after.map_or(String::new(), |d| {
            format!(": it asks to wait {} s", d.as_secs())
        });
        let token = match &self.kind {
            Kind::Hf { token: None, .. } => ", and a token in HF_TOKEN raises the limit",
            _ => "",
        };
        CoreError::Http {
            status,
            key: format!("{key} (too many requests{wait}{token})"),
        }
    }

    fn display_key(&self, key: &str) -> String {
        match &self.kind {
            Kind::Https { url } => scrub(url.as_str()),
            Kind::Hf { repo, .. } => format!("hf://datasets/{repo}/{key}"),
            Kind::S3 { bucket, .. } => format!("s3://{bucket}/{key}"),
        }
    }

    async fn auth_headers(
        &self,
        url: &Url,
        path: &str,
        query: &[(String, String)],
    ) -> Result<Vec<(&'static str, String)>> {
        if let Kind::Hf {
            token: Some(t),
            endpoint,
            ..
        } = &self.kind
        {
            return Ok(if url.origin() == endpoint.origin() {
                vec![("authorization", format!("Bearer {t}"))]
            } else {
                Vec::new()
            });
        }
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
        let (url, path) = self.object_url(key, query)?;
        self.send_to(url, path, key, query, headers, reserve, cx)
            .await
    }

    /// [`Self::send`] to an address.
    #[allow(clippy::too_many_arguments)]
    async fn send_to(
        &self,
        start: Url,
        path: String,
        key: &str,
        query: &[(String, String)],
        headers: &[(&'static str, String)],
        reserve: u64,
        cx: &ProbeCx,
    ) -> Result<Inflight> {
        let mut attempt = 0u32;
        let mut hops = 0u32;
        let mut url = start.clone();
        loop {
            cx.check_cancel()?;
            let permit = cx.limiter.acquire(&cx.cancel).await?;
            let reservation = cx.budget.reserve(reserve)?;
            let guard = InflightGuard::new(&cx.telemetry);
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
                    if matches!(self.kind, Kind::Hf { .. })
                        && st.is_redirection()
                        && let Some(to) = header_str(resp.headers(), reqwest::header::LOCATION)
                    {
                        hops += 1;
                        url = self.redirect(&url, &to, hops, key)?;
                        continue;
                    }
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
                        let e = CoreError::http(st.as_u16(), &self.display_key(key));
                        return Err(if st == StatusCode::TOO_MANY_REQUESTS {
                            self.throttled(e, parse_retry_after(resp.headers()))
                        } else {
                            e
                        });
                    }
                    parse_retry_after(resp.headers())
                }
            };
            drop((permit, reservation, guard));
            cx.telemetry.add(&cx.telemetry.retries, 1);
            cx.sleep(cx.retry.delay(attempt, retry_after)).await?;
            attempt += 1;
            // A signed address may have run out: ask for a new one.
            url = start.clone();
        }
    }

    /// Where a Hugging Face file is redirected to: never from https to
    /// http, and never to a service inside the network.
    fn redirect(&self, from: &Url, to: &str, hops: u32, key: &str) -> Result<Url> {
        let bad = |why: &str| {
            CoreError::corrupt("http", &self.display_key(key), format!("redirect: {why}"))
        };
        if hops > MAX_REDIRECTS {
            return Err(bad("too many"));
        }
        let u = from.join(to).map_err(|_| bad("not an address"))?;
        if u.scheme() != from.scheme() && u.scheme() != "https" {
            return Err(bad("not https"));
        }
        // A server inside the network may name another; one outside may not.
        if crate::location::is_internal_http(&u) && !crate::location::is_internal_http(from) {
            return Err(bad("to an address inside the network"));
        }
        Ok(u)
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
    /// The connection broke off after `got` bytes.
    Interrupted {
        got: Bytes,
        err: CoreError,
    },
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
                c = resp.chunk() => c,
            };
            let chunk = match chunk {
                Ok(c) => c,
                Err(e) => {
                    reservation.settle(buf.len() as u64);
                    return Ok(Body::Interrupted {
                        got: buf.freeze(),
                        err: CoreError::network(e),
                    });
                }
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

/// The address of `rel="next"` in a `Link` header.
fn next_link(v: &str) -> Option<String> {
    v.split(',').find_map(|part| {
        let (url, rel) = part.split_once('>')?;
        rel.contains("rel=\"next\"")
            .then(|| url.trim().trim_start_matches('<').to_string())
    })
}

/// The files of one page of a Hugging Face repository tree.
fn parse_hf_tree(body: &[u8], prefix: &str) -> Result<Vec<ListEntry>> {
    #[derive(serde::Deserialize)]
    struct Entry {
        r#type: String,
        path: String,
        #[serde(default)]
        size: u64,
        #[serde(default)]
        oid: Option<String>,
    }
    let v: Vec<Entry> = serde_json::from_slice(body)
        .map_err(|_| CoreError::corrupt("hf", prefix, "not a repository listing"))?;
    Ok(v.into_iter()
        .filter(|e| e.r#type == "file")
        .map(|e| ListEntry {
            key: e.path,
            size: e.size,
            mtime_ms: None,
            etag: e.oid,
        })
        .collect())
}

fn header_str(h: &HeaderMap, name: reqwest::header::HeaderName) -> Option<String> {
    h.get(name)?.to_str().ok().map(str::to_string)
}

/// How many levels of `/`-delimited prefixes a listing walks down before it
/// lists what it found in parallel.
const MAX_LIST_DEPTH: usize = 3;

impl HttpReader {
    /// Fetch the rest of `span` after a body broke off with `got` bytes:
    /// the remaining range only, pinned to `etag`, with the same backoff
    /// and attempt cap as status retries.
    async fn resume(
        &self,
        key: &str,
        span: Range<u64>,
        got: Bytes,
        etag: Option<&str>,
        err: CoreError,
        cx: &ProbeCx,
    ) -> Result<Bytes> {
        let want = span.end.saturating_sub(span.start);
        let mut buf = BytesMut::from(&got[..]);
        let mut err = err;
        let mut attempt = 0u32;
        while (buf.len() as u64) < want {
            if attempt >= cx.retry.max_retries {
                return Err(err);
            }
            cx.telemetry.add(&cx.telemetry.retries, 1);
            cx.sleep(cx.retry.delay(attempt, None)).await?;
            attempt += 1;
            let from = span.start + buf.len() as u64;
            let mut headers = vec![("range", format!("bytes={from}-{}", span.end - 1))];
            if let Some(e) = etag {
                headers.push(("if-match", e.to_string()));
            }
            cx.telemetry.add(&cx.telemetry.get, 1);
            let inflight = self.send(key, &[], &headers, span.end - from, cx).await?;
            let st = inflight.resp.status();
            if st != StatusCode::PARTIAL_CONTENT {
                drop(inflight);
                return Err(if st == StatusCode::OK {
                    cx.telemetry.range_ignored.store(true, Ordering::SeqCst);
                    CoreError::RangeIgnored(self.display_key(key))
                } else {
                    self.status_error(st, key)
                });
            }
            let start = header_str(inflight.resp.headers(), CONTENT_RANGE)
                .and_then(|v| parse_content_range(&v))
                .and_then(|(s, _)| s);
            if start != Some(from) {
                return Err(CoreError::corrupt(
                    "http",
                    &self.display_key(key),
                    "resumed range starts elsewhere",
                ));
            }
            match inflight.read(span.end - from, cx).await? {
                Body::Complete(b) => {
                    buf.extend_from_slice(&b);
                    if (buf.len() as u64) < want {
                        return Err(CoreError::corrupt(
                            "http",
                            &self.display_key(key),
                            "short resumed range body",
                        ));
                    }
                }
                Body::Overflow => {
                    return Err(CoreError::corrupt(
                        "http",
                        &self.display_key(key),
                        "resumed range body too long",
                    ));
                }
                Body::Interrupted { got, err: e } => {
                    buf.extend_from_slice(&got);
                    err = e;
                }
            }
        }
        Ok(buf.freeze())
    }

    /// Every file below `prefix` of a Hugging Face repository. A directory
    /// that is not there lists as empty; a path that is a file, as itself.
    async fn list_hf(&self, prefix: &str, cx: &ProbeCx) -> Result<Vec<ListEntry>> {
        let Kind::Hf {
            endpoint,
            repo,
            revision,
            ..
        } = &self.kind
        else {
            return Ok(Vec::new());
        };
        let dir = prefix.trim_end_matches('/');
        // A file is found in the directory that holds it.
        let (at, recursive) = if prefix.is_empty() || prefix.ends_with('/') {
            (dir, true)
        } else {
            (dir.rsplit_once('/').map_or("", |(d, _)| d), false)
        };
        let mut url = endpoint.clone();
        let mut path = format!(
            "/api/datasets/{repo}/tree/{}",
            sigv4::encode_query(revision)
        );
        if !at.is_empty() {
            path.push('/');
            path.push_str(&sigv4::encode_path(at));
        }
        url.set_path(&path);
        url.set_query(Some(&format!("recursive={recursive}&limit=1000")));
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        loop {
            if !seen.insert(url.to_string()) {
                return Err(CoreError::corrupt("hf", prefix, "repeated listing page"));
            }
            let mut attempt = 0u32;
            let (page, next) = loop {
                cx.telemetry.add(&cx.telemetry.list, 1);
                let inflight = self
                    .send_to(url.clone(), path.clone(), prefix, &[], &[], 0, cx)
                    .await?;
                let st = inflight.resp.status();
                if st == StatusCode::NOT_FOUND && !at.is_empty() {
                    return Ok(Vec::new());
                }
                if !st.is_success() {
                    drop(inflight);
                    return Err(self.status_error(st, prefix));
                }
                let next = header_str(inflight.resp.headers(), reqwest::header::LINK)
                    .and_then(|l| next_link(&l));
                match inflight.read(64 << 20, cx).await? {
                    Body::Complete(b) => break (parse_hf_tree(&b, prefix)?, next),
                    Body::Overflow => {
                        return Err(CoreError::corrupt("hf", prefix, "listing page too large"));
                    }
                    Body::Interrupted { err, .. } => {
                        if attempt >= cx.retry.max_retries {
                            return Err(err);
                        }
                        cx.telemetry.add(&cx.telemetry.retries, 1);
                        cx.sleep(cx.retry.delay(attempt, None)).await?;
                        attempt += 1;
                    }
                }
            };
            out.extend(page.into_iter().filter(|e| e.key.starts_with(prefix)));
            match next.and_then(|n| url.join(&n).ok()) {
                // The token goes with it: only to the same server.
                Some(n) if n.origin() == endpoint.origin() => url = n,
                Some(_) => {
                    return Err(CoreError::corrupt(
                        "hf",
                        prefix,
                        "the next listing page is on another server",
                    ));
                }
                None => break,
            }
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out.dedup_by(|a, b| a.key == b.key);
        Ok(out)
    }

    /// One `ListObjectsV2` page, asked again when its body breaks off.
    async fn list_page(
        &self,
        q: &[(String, String)],
        prefix: &str,
        cx: &ProbeCx,
    ) -> Result<ListPage> {
        let mut attempt = 0u32;
        loop {
            cx.telemetry.add(&cx.telemetry.list, 1);
            let inflight = self.send("", q, &[], 0, cx).await?;
            let st = inflight.resp.status();
            if !st.is_success() {
                drop(inflight);
                return Err(self.status_error(st, prefix));
            }
            match inflight.read(64 << 20, cx).await? {
                Body::Complete(b) => return Ok(parse_list_page(&String::from_utf8_lossy(&b))),
                Body::Overflow => {
                    return Err(CoreError::corrupt("s3", prefix, "listing page too large"));
                }
                Body::Interrupted { err, .. } => {
                    if attempt >= cx.retry.max_retries {
                        return Err(err);
                    }
                    cx.telemetry.add(&cx.telemetry.retries, 1);
                    cx.sleep(cx.retry.delay(attempt, None)).await?;
                    attempt += 1;
                }
            }
        }
    }

    /// Every page below `prefix`: all objects, or with `delimited` the
    /// objects directly below it and its child prefixes (`…/`).
    async fn list_stream(
        &self,
        prefix: &str,
        delimited: bool,
        cx: &ProbeCx,
    ) -> Result<(Vec<ListEntry>, Vec<String>)> {
        let mut entries = Vec::new();
        let mut prefixes = Vec::new();
        let mut token: Option<String> = None;
        let mut seen_tokens: std::collections::HashSet<String> = std::collections::HashSet::new();
        loop {
            let mut q = vec![
                ("list-type".to_string(), "2".to_string()),
                ("prefix".to_string(), prefix.to_string()),
                ("encoding-type".to_string(), "url".to_string()),
            ];
            if delimited {
                q.push(("delimiter".to_string(), "/".to_string()));
            }
            if let Some(t) = &token {
                q.push(("continuation-token".to_string(), t.clone()));
            }
            let page = self.list_page(&q, prefix, cx).await?;
            entries.extend(page.entries);
            prefixes.extend(page.prefixes);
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
        // A child prefix must lie below its parent, or the walk could loop.
        prefixes.retain(|p| p.len() > prefix.len() && p.starts_with(prefix));
        prefixes.sort();
        prefixes.dedup();
        Ok((entries, prefixes))
    }

    /// [`Self::list_stream`] for each of `prefixes`, `width` at a time.
    async fn list_many(
        &self,
        prefixes: Vec<String>,
        delimited: bool,
        width: usize,
        cx: &ProbeCx,
    ) -> Result<Vec<(Vec<ListEntry>, Vec<String>)>> {
        use futures::{StreamExt, TryStreamExt};
        futures::stream::iter(prefixes)
            .map(|p| async move { self.list_stream(&p, delimited, cx).await })
            .buffer_unordered(width.max(1))
            .try_collect()
            .await
    }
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
                let (start, total) = header_str(&headers, CONTENT_RANGE)
                    .and_then(|v| parse_content_range(&v))
                    .and_then(|(s, t)| Some((s, t?)))
                    .ok_or_else(|| {
                        CoreError::corrupt(
                            "http",
                            &self.display_key(key),
                            "206 without Content-Range total",
                        )
                    })?;
                let bytes = match inflight.read(n, cx).await? {
                    Body::Complete(bytes) => bytes,
                    Body::Overflow => {
                        return Err(CoreError::corrupt(
                            "http",
                            &self.display_key(key),
                            "206 body longer than requested",
                        ));
                    }
                    Body::Interrupted { got, err } => match start {
                        Some(start) if start < total && total - start <= n => {
                            self.resume(key, start..total, got, etag.as_deref(), err, cx)
                                .await?
                        }
                        _ => return Err(err),
                    },
                };
                if (bytes.len() as u64) > total {
                    return Err(CoreError::corrupt(
                        "http",
                        &self.display_key(key),
                        "206 body exceeds Content-Range total",
                    ));
                }
                Ok(SuffixRead {
                    bytes,
                    total_size: total,
                    etag,
                })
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
                    // A server that ignores Range cannot resume a body.
                    Body::Interrupted { err, .. } => Err(err),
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
        let etag = if_match
            .map(str::to_string)
            .or_else(|| header_str(inflight.resp.headers(), ETAG));
        match st {
            StatusCode::PARTIAL_CONTENT => {
                let b = match inflight.read(len, cx).await? {
                    Body::Complete(b) => b,
                    Body::Overflow => Bytes::new(),
                    Body::Interrupted { got, err } => {
                        self.resume(key, range.clone(), got, etag.as_deref(), err, cx)
                            .await?
                    }
                };
                if b.len() as u64 == len {
                    Ok(b)
                } else {
                    Err(CoreError::corrupt(
                        "http",
                        &self.display_key(key),
                        "short or long range body",
                    ))
                }
            }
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
                    // A server that ignores Range cannot resume a body.
                    Body::Interrupted { err, .. } => Err(err),
                }
            }
            other => {
                drop(inflight);
                Err(self.status_error(other, key))
            }
        }
    }

    /// A prefix whose first page is not truncated is that one page.
    /// Otherwise lists `/`-delimited levels first (up to [`MAX_LIST_DEPTH`], while
    /// at least two but fewer prefixes than the concurrency limit are
    /// known), then lists the
    /// prefixes found in parallel. Without child prefixes this is one
    /// paginated stream.
    async fn list_prefix(&self, prefix: &str, cx: &ProbeCx) -> Result<Vec<ListEntry>> {
        if let Kind::Hf { .. } = &self.kind {
            return self.list_hf(prefix, cx).await;
        }
        if matches!(self.kind, Kind::Https { .. }) {
            return Err(CoreError::Unsupported(
                "listing is not available over plain HTTPS".into(),
            ));
        }
        // One plain page first: a prefix that fits in it (most tables'
        // metadata, small tables) costs a single request.
        let q = vec![
            ("list-type".to_string(), "2".to_string()),
            ("prefix".to_string(), prefix.to_string()),
            ("encoding-type".to_string(), "url".to_string()),
        ];
        let first = self.list_page(&q, prefix, cx).await?;
        if !first.truncated {
            let mut out = first.entries;
            out.sort_by(|a, b| a.key.cmp(&b.key));
            out.dedup_by(|a, b| a.key == b.key);
            return Ok(out);
        }
        let width = cx.limiter.limit().max(1);
        let (mut out, mut frontier) = self.list_stream(prefix, true, cx).await?;
        let mut depth = 1;
        // A single child prefix gains nothing from another delimited level.
        while frontier.len() >= 2 && depth < MAX_LIST_DEPTH && frontier.len() < width {
            let level = self.list_many(frontier, true, width, cx).await?;
            frontier = Vec::new();
            for (entries, prefixes) in level {
                out.extend(entries);
                frontier.extend(prefixes);
            }
            depth += 1;
        }
        for (entries, _) in self.list_many(frontier, false, width, cx).await? {
            out.extend(entries);
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out.dedup_by(|a, b| a.key == b.key);
        Ok(out)
    }
}

/// One parsed `ListObjectsV2` page.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ListPage {
    pub entries: Vec<ListEntry>,
    /// `CommonPrefixes` of a delimited listing.
    pub prefixes: Vec<String>,
    pub truncated: bool,
    pub next_token: Option<String>,
}

/// Undo XML character escapes and references.
pub(crate) fn xml_unescape(s: &str) -> String {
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

/// The raw text of the first `<name>…</name>` element in `xml`.
pub(crate) fn xml_tag<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let s = xml.find(&open)? + open.len();
    let e = xml[s..].find(&close)? + s;
    Some(&xml[s..e])
}

/// A key of a listing sent with `encoding-type=url`: percent-encoded, with
/// `+` for a space.
fn url_decode_key(s: &str) -> String {
    let s = s.replace('+', " ");
    percent_encoding::percent_decode_str(&s)
        .decode_utf8_lossy()
        .into_owned()
}

/// Parse a `ListObjectsV2` XML response. Keys and prefixes are decoded when
/// the response says `<EncodingType>url</EncodingType>`.
pub fn parse_list_page(xml: &str) -> ListPage {
    let url_encoded = xml_tag(xml, "EncodingType").is_some_and(|v| v.trim() == "url");
    let name = |raw: &str| {
        let s = xml_unescape(raw);
        if url_encoded { url_decode_key(&s) } else { s }
    };
    let mut page = ListPage {
        truncated: xml_tag(xml, "IsTruncated").is_some_and(|v| v.trim() == "true"),
        next_token: xml_tag(xml, "NextContinuationToken").map(xml_unescape),
        ..ListPage::default()
    };
    let mut rest = xml;
    while let Some(s) = rest.find("<Contents>") {
        let body_start = s + "<Contents>".len();
        let Some(e) = rest[body_start..].find("</Contents>") else {
            break;
        };
        let block = &rest[body_start..body_start + e];
        if let Some(key) = xml_tag(block, "Key") {
            page.entries.push(ListEntry {
                key: name(key),
                size: xml_tag(block, "Size")
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0),
                mtime_ms: xml_tag(block, "LastModified")
                    .and_then(|v| chrono::DateTime::parse_from_rfc3339(v.trim()).ok())
                    .map(|d| d.timestamp_millis()),
                etag: xml_tag(block, "ETag").map(xml_unescape),
            });
        }
        rest = &rest[body_start + e..];
    }
    let mut rest = xml;
    while let Some(s) = rest.find("<CommonPrefixes>") {
        let body_start = s + "<CommonPrefixes>".len();
        let Some(e) = rest[body_start..].find("</CommonPrefixes>") else {
            break;
        };
        if let Some(p) = xml_tag(&rest[body_start..body_start + e], "Prefix") {
            page.prefixes.push(name(p));
        }
        rest = &rest[body_start + e..];
    }
    page
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_public_redirect_stays_public_and_encrypted() {
        let r = HttpReader::hugging_face_at("https://huggingface.co", "o/n", "main", None).unwrap();
        let from: Url = "https://huggingface.co/datasets/o/n/resolve/main/a"
            .parse()
            .unwrap();
        assert!(
            r.redirect(&from, "https://cdn.example.com/a", 1, "a")
                .is_ok()
        );
        assert!(r.redirect(&from, "/elsewhere", 1, "a").is_ok());
        for bad in [
            "http://cdn.example.com/a",
            "https://169.254.169.254/latest",
            "https://localhost/a",
            "file:///etc/passwd",
        ] {
            assert!(r.redirect(&from, bad, 1, "a").is_err(), "{bad}");
        }
        assert!(r.redirect(&from, "/a", MAX_REDIRECTS + 1, "a").is_err());
    }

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
        let (u, p) = r.object_url("a b/c.parquet", &[]).unwrap();
        assert_eq!(u.as_str(), "http://127.0.0.1:9000/bkt/a%20b/c.parquet");
        assert_eq!(p, "/bkt/a%20b/c.parquet");
        let (u, _) = r
            .object_url(
                "",
                &[
                    ("prefix".into(), "a/".into()),
                    ("list-type".into(), "2".into()),
                ],
            )
            .unwrap();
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
        let (u, p) = r.object_url("k", &[]).unwrap();
        assert_eq!(u.as_str(), "https://bkt.s3.eu-west-1.amazonaws.com/k");
        assert_eq!(p, "/k");
    }

    /// The second line of defence, behind the bucket-name check: a host that
    /// is not `<bucket>.<endpoint host>` is an error, never the endpoint.
    #[test]
    fn a_host_the_url_did_not_take_is_an_error() {
        let opts = StoreOptions {
            anonymous: true,
            region: Some("us-east-1".into()),
            ..StoreOptions::default()
        };
        let mut r = HttpReader::s3("b", &opts).unwrap();
        assert!(r.object_url("k", &[]).is_ok());
        for bad in ["evil%2Ecom:x", "evil.com/", "evil.com?", "evil.com#", "B"] {
            if let Kind::S3 { bucket, .. } = &mut r.kind {
                *bucket = bad.into();
            }
            assert!(r.object_url("k", &[]).is_err(), "{bad}");
        }
    }
}
