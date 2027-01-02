//! HTTP(S), S3, Google Cloud Storage, Azure Blob Storage and Hugging Face
//! reader. Only `GET` requests are built here:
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

use base64::Engine as _;

use super::creds::CredentialChain;
use super::sigv4::{self, EMPTY_SHA256, SignRequest};
use super::tokens::{AzureAuth, Cloud, Tokens, shared_key};
use super::{
    AimdPermit, Deleted, Gone, InflightGuard, ListEntry, ProbeCx, RangeReader, Reservation,
    Restore, StoreOptions, SuffixRead,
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
    /// Read and listed through the S3-compatible API, signed in with a
    /// Google token.
    Gcs {
        bucket: String,
        endpoint: Url,
        tokens: Option<Tokens>,
    },
    Azure {
        account: String,
        container: String,
        endpoint: Url,
        /// The store as it is written in addresses.
        shown: String,
        auth: AzureAuth,
        /// Sizes learnt from listings: Azure reads no range from the end.
        sizes: std::sync::Mutex<std::collections::HashMap<String, u64>>,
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
const GCS_ENDPOINT: &str = "https://storage.googleapis.com";
/// The Blob service version asked for.
const AZURE_VERSION: &str = "2021-12-02";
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

fn owned(q: &[(&str, &str)]) -> Vec<(String, String)> {
    q.iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

fn no_s3_endpoint(opts: &StoreOptions) -> Result<()> {
    if opts.endpoint.is_some() {
        return Err(CoreError::InvalidArgument(
            "an endpoint is for S3-compatible stores (s3://)".into(),
        ));
    }
    Ok(())
}

/// `endpoint/bucket/key?query`, and its path.
fn path_style(
    endpoint: &Url,
    bucket: &str,
    key: &str,
    query: &[(String, String)],
) -> (Url, String) {
    let mut path = endpoint.path().trim_end_matches('/').to_string();
    path.push('/');
    path.push_str(&sigv4::encode_query(bucket));
    if !key.is_empty() {
        path.push('/');
        path.push_str(&sigv4::encode_path(key));
    }
    let mut u = endpoint.clone();
    u.set_path(&path);
    let q: Vec<String> = query
        .iter()
        .map(|(k, v)| format!("{}={}", sigv4::encode_query(k), sigv4::encode_query(v)))
        .collect();
    u.set_query((!q.is_empty()).then(|| q.join("&")).as_deref());
    (u, path)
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

    /// Reader for `gs://bucket/...`. Only `STORAGE_EMULATOR_HOST` names
    /// another server, which is sent no one's login.
    pub fn gcs(bucket: &str, opts: &StoreOptions) -> Result<Self> {
        no_s3_endpoint(opts)?;
        let emulator = super::creds::real_env("STORAGE_EMULATOR_HOST");
        let endpoint = match &emulator {
            Some(e) if e.contains("://") => crate::location::parse_endpoint(e)?,
            Some(e) => crate::location::parse_endpoint(&format!("http://{e}"))?,
            None => crate::location::parse_endpoint(GCS_ENDPOINT)?,
        };
        Ok(Self {
            client: build_client()?,
            kind: Kind::Gcs {
                bucket: bucket.to_string(),
                endpoint,
                tokens: (!opts.anonymous && emulator.is_none())
                    .then(|| Tokens::new(Cloud::Google, super::creds::real_env)),
            },
            creds: None,
            anonymous_fallback: AtomicBool::new(false),
        })
    }

    /// Reader for a container of an Azure account. Only
    /// `AZURE_STORAGE_BLOB_ENDPOINT` names another server.
    pub fn azure(
        account: &str,
        suffix: &str,
        container: &str,
        opts: &StoreOptions,
    ) -> Result<Self> {
        no_s3_endpoint(opts)?;
        let env = super::creds::real_env;
        let emulator = env("AZURE_STORAGE_BLOB_ENDPOINT");
        let endpoint = crate::location::parse_endpoint(
            &emulator
                .clone()
                .unwrap_or_else(|| format!("https://{account}.blob.{suffix}")),
        )?;
        let auth = if opts.anonymous {
            AzureAuth::None
        } else {
            match AzureAuth::from_env(account, suffix, env)? {
                AzureAuth::Token(_) if emulator.is_some() => AzureAuth::None,
                a => a,
            }
        };
        Ok(Self {
            client: build_client()?,
            kind: Kind::Azure {
                account: account.to_string(),
                container: container.to_string(),
                endpoint,
                shown: format!("abfss://{container}@{account}.dfs.{suffix}"),
                auth,
                sizes: std::sync::Mutex::default(),
            },
            creds: None,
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
    /// opens private and gated ones unless `opts.anonymous` is set.
    pub fn hugging_face(repo: &str, revision: &str) -> Result<Self> {
        Self::hugging_face_with(repo, revision, &StoreOptions::default())
    }

    /// [`Self::hugging_face`] with storage options (`anonymous` suppresses `HF_TOKEN`).
    pub fn hugging_face_with(repo: &str, revision: &str, opts: &StoreOptions) -> Result<Self> {
        let token = if opts.anonymous {
            None
        } else {
            std::env::var("HF_TOKEN")
                .ok()
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
        };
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
            Kind::Gcs {
                bucket, endpoint, ..
            } => Ok(path_style(endpoint, bucket, key, query)),
            Kind::Azure {
                container,
                endpoint,
                auth,
                ..
            } => {
                let mut q = query.to_vec();
                if let AzureAuth::Sas(s) = auth {
                    q.extend(s.0.iter().cloned());
                }
                Ok(path_style(endpoint, container, key, &q))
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
            Kind::Gcs { bucket, .. } => format!("gs://{bucket}/{key}"),
            Kind::Azure { shown, .. } => format!("{shown}/{key}"),
        }
    }

    async fn auth_headers(
        &self,
        url: &Url,
        path: &str,
        query: &[(String, String)],
        headers: &[(&'static str, String)],
    ) -> Result<Vec<(&'static str, String)>> {
        let bearer = |t: Option<String>| {
            if t.is_none() {
                self.anonymous_fallback.store(true, Ordering::SeqCst);
            }
            t.map(|t| ("authorization", format!("Bearer {t}")))
        };
        match &self.kind {
            Kind::Gcs { tokens, .. } => {
                let t = match tokens {
                    Some(t) => bearer(t.get().await?),
                    None => None,
                };
                return Ok(t.into_iter().collect());
            }
            Kind::Azure { account, auth, .. } => {
                let mut h = vec![("x-ms-version", AZURE_VERSION.to_string())];
                match auth {
                    AzureAuth::None | AzureAuth::Sas(_) => {}
                    AzureAuth::Token(t) => h.extend(bearer(t.get().await?)),
                    AzureAuth::Key(k) => {
                        let now = chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT");
                        h.push(("x-ms-date", now.to_string()));
                        let of = |n: &str| {
                            headers
                                .iter()
                                .find(|(k, _)| *k == n)
                                .map_or("", |(_, v)| v.as_str())
                        };
                        let a =
                            shared_key(account, &k.0, path, query, &h, of("range"), of("if-match"));
                        h.push(("authorization", a));
                    }
                }
                return Ok(h);
            }
            _ => {}
        }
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
            for (k, v) in self.auth_headers(&url, &path, query, headers).await? {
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
            401 | 403 if self.used_anonymous_fallback() => CoreError::access_denied(&format!(
                "{k} (no {} login was found on this machine, so it was asked for without one)",
                match self.kind {
                    Kind::Gcs { .. } => "Google Cloud",
                    Kind::Azure { .. } => "Azure",
                    _ => "AWS",
                }
            )),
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

/// A version of an S3 object, or a delete marker.
struct StoredVersion {
    marker: bool,
    latest: bool,
    entry: ListEntry,
    id: String,
}

/// Every version and marker of a page of `ListObjectVersions`, as listed.
fn parse_versions_page(xml: &str) -> Vec<StoredVersion> {
    let url_encoded = xml_tag(xml, "EncodingType").is_some_and(|v| v.trim() == "url");
    let mut out = Vec::new();
    let mut rest = xml;
    loop {
        let (v, m) = (rest.find("<Version>"), rest.find("<DeleteMarker>"));
        let (at, name, marker) = match (v, m) {
            (Some(v), Some(m)) if m < v => (m, "DeleteMarker", true),
            (Some(v), _) => (v, "Version", false),
            (None, Some(m)) => (m, "DeleteMarker", true),
            (None, None) => break,
        };
        let close = format!("</{name}>");
        let from = at + name.len() + 2;
        let Some(len) = rest[from..].find(&close) else {
            break;
        };
        let block = &rest[from..from + len];
        rest = &rest[from + len + close.len()..];
        let (Some(key), Some(id)) = (xml_tag(block, "Key"), xml_tag(block, "VersionId")) else {
            continue;
        };
        let key = xml_unescape(key);
        out.push(StoredVersion {
            marker,
            latest: xml_tag(block, "IsLatest").is_some_and(|v| v.trim() == "true"),
            entry: ListEntry {
                key: if url_encoded {
                    url_decode_key(&key)
                } else {
                    key
                },
                size: xml_tag(block, "Size")
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0),
                mtime_ms: xml_tag(block, "LastModified").and_then(millis),
                etag: xml_tag(block, "ETag").map(xml_unescape),
            },
            id: xml_unescape(id),
        });
    }
    out
}

/// A deleted object of a page of Google's JSON listing.
fn gcs_gone(v: &serde_json::Value) -> Option<Gone> {
    let s = |k: &str| v.get(k).and_then(serde_json::Value::as_str);
    let soft = s("softDeleteTime").is_some();
    Some(Gone {
        key: s("name")?.to_string(),
        size: s("size")?.parse().ok()?,
        created_ms: s("timeCreated").and_then(millis),
        deleted_ms: Some(
            s("softDeleteTime")
                .or_else(|| s("timeDeleted"))
                .and_then(millis)?,
        ),
        expires_ms: s("hardDeleteTime").and_then(millis),
        id: s("generation")?.to_string(),
        md5: s("md5Hash")
            .and_then(|h| base64::engine::general_purpose::STANDARD.decode(h).ok())
            .map(hex::encode),
        how: if soft {
            Restore::Undelete
        } else {
            Restore::Copy
        },
    })
}

impl HttpReader {
    /// A listing page's text; the error of a refused one.
    async fn page_text(
        &self,
        url: Url,
        path: String,
        q: &[(String, String)],
        prefix: &str,
        cx: &ProbeCx,
    ) -> Result<String> {
        let mut attempt = 0u32;
        loop {
            cx.telemetry.add(&cx.telemetry.list, 1);
            let inflight = self
                .send_to(url.clone(), path.clone(), prefix, q, &[], 0, cx)
                .await?;
            let st = inflight.resp.status();
            if !st.is_success() {
                drop(inflight);
                return Err(self.status_error(st, prefix));
            }
            match inflight.read(64 << 20, cx).await? {
                Body::Complete(b) => return Ok(String::from_utf8_lossy(&b).into_owned()),
                Body::Overflow => {
                    return Err(CoreError::corrupt("http", prefix, "listing page too large"));
                }
                Body::Interrupted { err, .. } if attempt >= cx.retry.max_retries => {
                    return Err(err);
                }
                Body::Interrupted { .. } => {
                    cx.telemetry.add(&cx.telemetry.retries, 1);
                    cx.sleep(cx.retry.delay(attempt, None)).await?;
                    attempt += 1;
                }
            }
        }
    }

    /// Deleted objects of a versioned bucket: those whose newest version is
    /// a delete marker.
    async fn deleted_s3(&self, prefix: &str, cx: &ProbeCx) -> Result<Deleted> {
        let mut all: Vec<StoredVersion> = Vec::new();
        let mut at: Option<(String, String)> = None;
        loop {
            let mut q = owned(&[
                ("versions", ""),
                ("encoding-type", "url"),
                ("prefix", prefix),
            ]);
            if let Some((k, v)) = &at {
                q.push(("key-marker".into(), k.clone()));
                if !v.is_empty() {
                    q.push(("version-id-marker".into(), v.clone()));
                }
            }
            let (url, path) = self.object_url("", &q)?;
            let xml = self.page_text(url, path, &q, prefix, cx).await?;
            all.extend(parse_versions_page(&xml));
            if xml_tag(&xml, "IsTruncated").map(str::trim) != Some("true") {
                break;
            }
            let encoded = xml_tag(&xml, "EncodingType").is_some_and(|v| v.trim() == "url");
            let next = xml_tag(&xml, "NextKeyMarker").map(|k| {
                let k = xml_unescape(k);
                (
                    if encoded { url_decode_key(&k) } else { k },
                    xml_tag(&xml, "NextVersionIdMarker")
                        .map(xml_unescape)
                        .unwrap_or_default(),
                )
            });
            if next.is_none() || next == at {
                return Err(CoreError::corrupt("s3", prefix, "repeated listing page"));
            }
            at = next;
        }
        // Versions other than `null` exist only where versioning was on.
        let kept = all.iter().any(|v| v.marker || v.id != "null");
        // Newest first within a key; some servers list the markers apart.
        all.sort_by(|a, b| a.entry.key.cmp(&b.entry.key));
        let mut out = Vec::new();
        for of in all.chunk_by(|a, b| a.entry.key == b.entry.key) {
            if !of.iter().any(|v| v.marker && v.latest) {
                continue;
            }
            let Some(at) = of.iter().position(|v| !v.marker) else {
                continue;
            };
            let data = &of[at];
            // Every marker over the version. One below it hides nothing.
            let markers: Vec<&StoredVersion> = of
                .iter()
                .enumerate()
                .filter(|(i, v)| v.marker && (*i < at || v.entry.mtime_ms >= data.entry.mtime_ms))
                .map(|(_, v)| v)
                .collect();
            out.push(Gone {
                key: data.entry.key.clone(),
                size: data.entry.size,
                created_ms: data.entry.mtime_ms,
                deleted_ms: markers.iter().filter_map(|m| m.entry.mtime_ms).min(),
                expires_ms: None,
                id: data.id.clone(),
                md5: None,
                how: Restore::Unmark(markers.iter().map(|m| m.id.clone()).collect()),
            });
        }
        Ok(Deleted {
            kept,
            files: out,
            times_reset: false,
        })
    }

    /// Soft-deleted and noncurrent objects of a Google bucket.
    async fn deleted_gcs(&self, prefix: &str, cx: &ProbeCx) -> Result<Deleted> {
        let Kind::Gcs {
            bucket, endpoint, ..
        } = &self.kind
        else {
            return Ok(Deleted::default());
        };
        let mut files: Vec<Gone> = Vec::new();
        let mut kept = false;
        for which in ["softDeleted", "versions"] {
            let mut token: Option<String> = None;
            loop {
                let mut q = owned(&[(which, "true"), ("prefix", prefix), ("maxResults", "1000")]);
                if let Some(t) = &token {
                    q.push(("pageToken".into(), t.clone()));
                }
                let (mut url, _) = path_style(endpoint, bucket, "", &q);
                let path = format!("/storage/v1/b/{}/o", sigv4::encode_query(bucket));
                url.set_path(&path);
                let text = match self.page_text(url, path, &q, prefix, cx).await {
                    Ok(t) => t,
                    // The bucket has no soft delete.
                    Err(CoreError::Http { status: 400, .. })
                        if which == "softDeleted" && token.is_none() =>
                    {
                        break;
                    }
                    Err(e) => return Err(e),
                };
                let v: serde_json::Value = serde_json::from_str(&text)
                    .map_err(|_| CoreError::corrupt("gcs", prefix, "not a listing"))?;
                kept |= which == "softDeleted";
                files.extend(
                    v.get("items")
                        .and_then(serde_json::Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(gcs_gone),
                );
                let next = v
                    .get("nextPageToken")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string);
                if next.is_none() {
                    break;
                }
                if next == token {
                    return Err(CoreError::corrupt("gcs", prefix, "repeated listing page"));
                }
                token = next;
            }
        }
        kept |= !files.is_empty();
        Ok(Deleted {
            kept,
            files: newest(files),
            times_reset: true,
        })
    }

    /// Soft-deleted blobs and earlier versions in an Azure container.
    async fn deleted_azure(&self, prefix: &str, cx: &ProbeCx) -> Result<Deleted> {
        let mut files = Vec::new();
        let mut live = std::collections::HashSet::new();
        // A flat account lists them among the others; one with directories
        // only on their own.
        let mut ways = vec![
            ("showonly", "deleted"),
            ("include", "deleted"),
            ("include", "deleted,versions"),
        ];
        let mut how = ways.pop().unwrap_or_default();
        let mut listed = false;
        let mut token: Option<String> = None;
        loop {
            let mut q = owned(&[
                ("restype", "container"),
                ("comp", "list"),
                ("prefix", prefix),
                how,
            ]);
            if let Some(t) = &token {
                q.push(("marker".into(), t.clone()));
            }
            let (url, path) = self.object_url("", &q)?;
            let xml = match self.page_text(url, path, &q, prefix, cx).await {
                Ok(x) => x,
                Err(
                    e @ CoreError::Http {
                        status: 400 | 409, ..
                    },
                ) if token.is_none() => match ways.pop() {
                    Some(w) => {
                        how = w;
                        continue;
                    }
                    None if listed => break,
                    None => return Err(e),
                },
                Err(e) => return Err(e),
            };
            listed = true;
            for b in xml_blocks(&xml, "Blob") {
                let Some(e) = azure_entry(b) else { continue };
                let is = |k: &str| xml_tag(b, k) == Some("true");
                let version = xml_tag(b, "VersionId").map(xml_unescape);
                if xml_tag(b, "Snapshot").is_some() {
                    continue;
                }
                let time = |k: &str| {
                    xml_tag(b, k)
                        .and_then(|t| chrono::DateTime::parse_from_rfc2822(t.trim()).ok())
                        .map(|d| d.timestamp_millis())
                };
                let how = if is("Deleted") {
                    // A version deleted on its own comes back with the blob
                    // but never as its current one.
                    if version.is_some() && !is("IsCurrentVersion") {
                        continue;
                    }
                    if xml_tag(b, "ResourceType") == Some("directory") {
                        Restore::Directory
                    } else {
                        Restore::Undelete
                    }
                } else if version.is_some() && !is("IsCurrentVersion") {
                    Restore::Copy
                } else {
                    live.insert(e.key);
                    continue;
                };
                let deleted_ms = time("DeletedTime");
                files.push(Gone {
                    created_ms: e.mtime_ms.or_else(|| time("Creation-Time")),
                    expires_ms: deleted_ms
                        .zip(
                            xml_tag(b, "RemainingRetentionDays")
                                .and_then(|d| d.trim().parse::<i64>().ok()),
                        )
                        .map(|(_, days)| chrono::Utc::now().timestamp_millis() + days * 86_400_000),
                    deleted_ms,
                    id: xml_tag(b, "DeletionId")
                        .map(xml_unescape)
                        .or(version)
                        .unwrap_or_default(),
                    key: e.key,
                    size: e.size,
                    md5: None,
                    how,
                });
            }
            let next = xml_tag(&xml, "NextMarker")
                .map(xml_unescape)
                .filter(|t| !t.is_empty());
            if next.is_none() {
                let soft = |g: &Gone| g.how != Restore::Copy;
                if how.0 == "showonly" || files.iter().any(soft) {
                    break;
                }
                how = ("showonly", "deleted");
                ways.clear();
                token = None;
                continue;
            }
            if next == token {
                return Err(CoreError::corrupt("azure", prefix, "repeated listing page"));
            }
            token = next;
        }
        files.retain(|g| !live.contains(&g.key));
        Ok(Deleted {
            kept: !files.is_empty(),
            files: newest(files),
            times_reset: false,
        })
    }
}

/// The last deleted version of each object.
fn newest(mut files: Vec<Gone>) -> Vec<Gone> {
    files.sort_by(|a, b| {
        a.key
            .cmp(&b.key)
            .then(b.created_ms.cmp(&a.created_ms))
            .then(b.deleted_ms.cmp(&a.deleted_ms))
    });
    files.dedup_by(|a, b| a.key == b.key);
    files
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
    #[allow(clippy::too_many_arguments)]
    async fn resume(
        &self,
        key: &str,
        query: &[(String, String)],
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
            let inflight = self.send(key, query, &headers, span.end - from, cx).await?;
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

    /// A range of an object, or of the version of it that `query` names.
    async fn range_of(
        &self,
        key: &str,
        query: &[(String, String)],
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
        let inflight = self.send(key, query, &headers, len, cx).await?;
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
                        self.resume(key, query, range.clone(), got, etag.as_deref(), err, cx)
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

    /// The end of an Azure object: by its listed size, else from its start,
    /// which tells the size.
    async fn azure_suffix(&self, key: &str, n: u64, cx: &ProbeCx) -> Result<SuffixRead> {
        let known = match &self.kind {
            Kind::Azure { sizes, .. } => sizes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(key)
                .copied(),
            _ => None,
        };
        let n = n.max(1);
        let mut at = known.map_or(0..n, |s| s.saturating_sub(n)..s.max(1));
        for _ in 0..3 {
            cx.telemetry.add(&cx.telemetry.get, 1);
            let want = at.end - at.start;
            let range = format!("bytes={}-{}", at.start, at.end - 1);
            let inflight = self.send(key, &[], &[("range", range)], want, cx).await?;
            let st = inflight.resp.status();
            let headers = inflight.resp.headers().clone();
            let etag = header_str(&headers, ETAG);
            if st == StatusCode::RANGE_NOT_SATISFIABLE {
                drop(inflight);
                if at.start > 0 {
                    // Shorter than its listing said.
                    at = 0..n;
                    continue;
                }
                return Ok(SuffixRead {
                    bytes: Bytes::new(),
                    total_size: 0,
                    etag,
                });
            }
            if !st.is_success() {
                drop(inflight);
                return Err(self.status_error(st, key));
            }
            let total = header_str(&headers, CONTENT_RANGE)
                .and_then(|v| parse_content_range(&v))
                .and_then(|(_, t)| t)
                .ok_or_else(|| {
                    CoreError::corrupt("http", &self.display_key(key), "no Content-Range total")
                })?;
            if at.end.min(total) == total && at.start <= total.saturating_sub(n) {
                let bytes = match inflight.read(want, cx).await? {
                    Body::Complete(b) => b,
                    Body::Overflow => {
                        return Err(CoreError::corrupt(
                            "http",
                            &self.display_key(key),
                            "206 body longer than requested",
                        ));
                    }
                    Body::Interrupted { got, err } => {
                        self.resume(key, &[], at.start..total, got, etag.as_deref(), err, cx)
                            .await?
                    }
                };
                let from = bytes.len().saturating_sub(n as usize);
                return Ok(SuffixRead {
                    bytes: bytes.slice(from..),
                    total_size: total,
                    etag,
                });
            }
            drop(inflight);
            at = total.saturating_sub(n)..total;
        }
        Err(CoreError::ObjectChanged(scrub(&self.display_key(key))))
    }

    /// The query of a listing page: `token` continues an earlier one.
    fn list_query(
        &self,
        prefix: &str,
        delimited: bool,
        token: Option<&str>,
    ) -> Vec<(String, String)> {
        let azure = matches!(self.kind, Kind::Azure { .. });
        let mut q: Vec<(&str, &str)> = if azure {
            vec![("restype", "container"), ("comp", "list")]
        } else {
            vec![("list-type", "2"), ("encoding-type", "url")]
        };
        q.push(("prefix", prefix));
        if delimited {
            q.push(("delimiter", "/"));
        }
        if let Some(t) = token {
            q.push((
                if azure {
                    "marker"
                } else {
                    "continuation-token"
                },
                t,
            ));
        }
        owned(&q)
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
                Body::Complete(b) => {
                    let text = String::from_utf8_lossy(&b);
                    let Kind::Azure { sizes, .. } = &self.kind else {
                        return Ok(parse_list_page(&text));
                    };
                    let page = parse_azure_page(&text);
                    let mut known = sizes
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    known.extend(page.entries.iter().map(|e| (e.key.clone(), e.size)));
                    return Ok(page);
                }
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
            let q = self.list_query(prefix, delimited, token.as_deref());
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
        if matches!(self.kind, Kind::Azure { .. }) {
            return self.azure_suffix(key, n, cx).await;
        }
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
                            self.resume(key, &[], start..total, got, etag.as_deref(), err, cx)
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
        self.range_of(key, &[], range, if_match, cx).await
    }
    async fn list_deleted(&self, prefix: &str, cx: &ProbeCx) -> Result<Deleted> {
        match &self.kind {
            Kind::S3 { .. } => self.deleted_s3(prefix, cx).await,
            Kind::Gcs { .. } => self.deleted_gcs(prefix, cx).await,
            Kind::Azure { .. } => self.deleted_azure(prefix, cx).await,
            _ => Err(CoreError::Unsupported(
                "this storage keeps no deleted files".into(),
            )),
        }
    }

    async fn get_gone(&self, gone: &Gone, range: Range<u64>, cx: &ProbeCx) -> Result<Bytes> {
        let name = match &self.kind {
            Kind::S3 { .. } => "versionId",
            Kind::Gcs { .. } => "generation",
            Kind::Azure { .. } => "versionid",
            _ => return Err(CoreError::not_found(&self.display_key(&gone.key))),
        };
        self.range_of(&gone.key, &owned(&[(name, &gone.id)]), range, None, cx)
            .await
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
        let q = self.list_query(prefix, false, None);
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

fn millis(rfc3339: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(rfc3339.trim())
        .ok()
        .map(|d| d.timestamp_millis())
}

/// The bodies of each `<name>` element of `xml`.
fn xml_blocks<'a>(xml: &'a str, name: &str) -> impl Iterator<Item = &'a str> {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    let mut rest = xml;
    std::iter::from_fn(move || {
        let from = rest.find(&open)? + open.len();
        let to = from + rest[from..].find(&close)?;
        let body = &rest[from..to];
        rest = &rest[to + close.len()..];
        Some(body)
    })
}

fn azure_name(block: &str) -> Option<String> {
    if let Some(n) = xml_tag(block, "Name") {
        return Some(xml_unescape(n));
    }
    // A name XML cannot hold is percent-encoded, and says so.
    let at = block.find("<Name Encoded=\"true\">")? + "<Name Encoded=\"true\">".len();
    let end = at + block[at..].find("</Name>")?;
    Some(
        percent_encoding::percent_decode_str(&block[at..end])
            .decode_utf8_lossy()
            .into_owned(),
    )
}

fn azure_entry(block: &str) -> Option<ListEntry> {
    let rfc2822 = |t: &str| {
        chrono::DateTime::parse_from_rfc2822(t.trim())
            .ok()
            .map(|d| d.timestamp_millis())
    };
    Some(ListEntry {
        key: azure_name(block)?,
        size: xml_tag(block, "Content-Length")
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0),
        mtime_ms: xml_tag(block, "Last-Modified").and_then(rfc2822),
        etag: xml_tag(block, "Etag").map(xml_unescape),
    })
}

/// Parse a page of Azure's `List Blobs`; directories are left out.
fn parse_azure_page(xml: &str) -> ListPage {
    let next = xml_tag(xml, "NextMarker")
        .map(xml_unescape)
        .filter(|t| !t.is_empty());
    ListPage {
        truncated: next.is_some(),
        next_token: next,
        entries: xml_blocks(xml, "Blob")
            .filter(|b| xml_tag(b, "ResourceType") != Some("directory"))
            .filter_map(azure_entry)
            .collect(),
        prefixes: xml_blocks(xml, "BlobPrefix")
            .filter_map(azure_name)
            .collect(),
    }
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

    #[test]
    fn versions_are_read_in_the_order_listed() {
        let xml = "<ListVersionsResult><EncodingType>url</EncodingType>\
            <DeleteMarker><Key>t/a%20b</Key><VersionId>m</VersionId><IsLatest>true</IsLatest><LastModified>2026-01-02T00:00:00.000Z</LastModified></DeleteMarker>\
            <Version><Key>t/a%20b</Key><VersionId>v</VersionId><IsLatest>false</IsLatest><LastModified>2026-01-01T00:00:00.000Z</LastModified><Size>7</Size></Version>\
            <Version><Key>t/c</Key><VersionId>null</VersionId><IsLatest>true</IsLatest><Size>1</Size></Version></ListVersionsResult>";
        let v = parse_versions_page(xml);
        let short: Vec<_> = v
            .iter()
            .map(|v| (v.marker, v.latest, v.entry.key.as_str(), v.id.as_str()))
            .collect();
        assert_eq!(
            short,
            [
                (true, true, "t/a b", "m"),
                (false, false, "t/a b", "v"),
                (false, true, "t/c", "null")
            ]
        );
        assert_eq!(v[1].entry.size, 7);
    }

    #[test]
    fn azure_pages_leave_directories_out() {
        let xml = "\u{feff}<EnumerationResults><Blobs>\
            <Blob><Name>t/a&amp;b</Name><Properties><Last-Modified>Sat, 12 Oct 2019 15:44:26 GMT</Last-Modified><Etag>0x8</Etag><Content-Length>5</Content-Length></Properties></Blob>\
            <Blob><Name Encoded=\"true\">t/%EF%BF%BE</Name><Properties><Content-Length>1</Content-Length></Properties></Blob>\
            <Blob><Name>t/d</Name><Properties><ResourceType>directory</ResourceType><Content-Length>0</Content-Length></Properties></Blob>\
            <BlobPrefix><Name>t/p/</Name></BlobPrefix></Blobs><NextMarker>n&amp;1</NextMarker></EnumerationResults>";
        let p = parse_azure_page(xml);
        let keys: Vec<_> = p.entries.iter().map(|e| e.key.as_str()).collect();
        assert_eq!(keys, ["t/a&b", "t/\u{fffe}"]);
        assert_eq!(p.entries[0].mtime_ms, Some(1_570_895_066_000));
        assert_eq!(p.prefixes, ["t/p/"]);
        assert_eq!(p.next_token.as_deref(), Some("n&1"));
        let last =
            parse_azure_page("<EnumerationResults><Blobs/><NextMarker /></EnumerationResults>");
        assert!(!last.truncated);
    }

    #[test]
    fn hugging_face_anonymous_omits_token() {
        let opts = StoreOptions {
            anonymous: true,
            ..StoreOptions::default()
        };
        let r = HttpReader::hugging_face_with("own/repo", "main", &opts).unwrap();
        match r.kind {
            Kind::Hf { token, .. } => assert!(token.is_none()),
            other => panic!("expected Kind::Hf, got {other:?}"),
        }
    }
}
