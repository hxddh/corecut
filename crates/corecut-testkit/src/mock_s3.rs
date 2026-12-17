//! A minimal S3-compatible HTTP/1.1 server for protocol tests. Path-style
//! addressing only; every response closes the connection.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A stored object.
#[derive(Debug, Clone)]
pub struct Obj {
    pub data: Bytes,
    pub etag: String,
    pub last_modified: String,
}

/// Behaviour switches.
#[derive(Debug, Default)]
pub struct Modes {
    /// Answer suffix ranges longer than a non-empty object with 416.
    pub suffix_416_when_longer: AtomicBool,
    /// Ignore `Range` and send the whole body with 200.
    pub ignore_range: AtomicBool,
    /// Respond 503 (`SlowDown`) to this many object requests first.
    pub throttle_next: AtomicU32,
    /// Respond 429 instead of 503 when throttling.
    pub throttle_with_429: AtomicBool,
    /// Delay before answering object requests, in milliseconds.
    pub delay_ms: AtomicU64,
    /// Delay before answering listings, in milliseconds.
    pub list_delay_ms: AtomicU64,
    /// Break off this many responses with a body (objects, listings) after
    /// [`Modes::drop_after_bytes`] body bytes, closing the connection.
    pub drop_body_next: AtomicU32,
    /// How many body bytes go out before a dropped response breaks off.
    pub drop_after_bytes: AtomicU64,
    /// Ignore `encoding-type=url` in listings (as some S3-compatible stores do).
    pub ignore_encoding_type: AtomicBool,
}

/// Request counters.
#[derive(Debug, Default)]
pub struct Counters {
    pub get_object: AtomicU64,
    pub head: AtomicU64,
    pub list: AtomicU64,
    pub other: AtomicU64,
    pub throttled: AtomicU64,
    pub body_bytes_written: AtomicU64,
    pub open_connections: AtomicU64,
}

#[derive(Clone)]
enum JsonDoc {
    Fixed(String),
    Dynamic(JsonFn),
}

impl std::fmt::Debug for JsonDoc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JsonDoc")
    }
}

#[derive(Debug, Default)]
struct State {
    objects: Mutex<BTreeMap<String, Obj>>,
    /// JSON documents by path (a REST catalog's endpoints), with the bearer
    /// token each requires.
    json: Mutex<BTreeMap<String, (Option<String>, JsonDoc)>>,
    /// Requests served per JSON path.
    json_hits: Mutex<BTreeMap<String, u64>>,
    modes: Modes,
    counters: Counters,
    page_size: AtomicU64,
}

/// A JSON document that changes per request: called with the request's
/// 0-based number for its path.
pub type JsonFn = Arc<dyn Fn(u64) -> String + Send + Sync>;

/// Handle to a running mock server.
#[derive(Debug, Clone)]
pub struct MockS3 {
    pub addr: SocketAddr,
    state: Arc<State>,
}

impl MockS3 {
    /// Start on an ephemeral port.
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let state = Arc::new(State::default());
        state.page_size.store(1000, Ordering::SeqCst);
        let st = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let st = Arc::clone(&st);
                tokio::spawn(async move {
                    st.counters.open_connections.fetch_add(1, Ordering::SeqCst);
                    let _ = handle(sock, &st).await;
                    st.counters.open_connections.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });
        Self { addr, state }
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn put(&self, bucket: &str, key: &str, data: impl Into<Bytes>) {
        self.put_with_mtime(bucket, key, data, "2026-01-01T00:00:00.000Z");
    }

    pub fn put_with_mtime(
        &self,
        bucket: &str,
        key: &str,
        data: impl Into<Bytes>,
        last_modified: &str,
    ) {
        let data: Bytes = data.into();
        let etag = format!("\"{:016x}-{}\"", fxhash(&data), data.len());
        self.state.objects.lock().expect("lock").insert(
            format!("{bucket}/{key}"),
            Obj {
                data,
                etag,
                last_modified: last_modified.to_string(),
            },
        );
    }

    /// Serves `body` as JSON at `path` (no leading `/`), answering 401
    /// unless the request carries `Authorization: Bearer <bearer>` when one
    /// is given.
    pub fn put_json(&self, path: &str, bearer: Option<&str>, body: &str) {
        self.state.json.lock().expect("lock").insert(
            path.to_string(),
            (bearer.map(str::to_string), JsonDoc::Fixed(body.to_string())),
        );
    }

    /// Like [`MockS3::put_json`], with a body computed per request.
    pub fn put_json_fn(
        &self,
        path: &str,
        bearer: Option<&str>,
        body: impl Fn(u64) -> String + Send + Sync + 'static,
    ) {
        self.state.json.lock().expect("lock").insert(
            path.to_string(),
            (bearer.map(str::to_string), JsonDoc::Dynamic(Arc::new(body))),
        );
    }

    /// How many requests the JSON document at `path` answered.
    pub fn json_hits(&self, path: &str) -> u64 {
        self.state
            .json_hits
            .lock()
            .expect("lock")
            .get(path)
            .copied()
            .unwrap_or(0)
    }

    pub fn modes(&self) -> &Modes {
        &self.state.modes
    }

    pub fn counters(&self) -> &Counters {
        &self.state.counters
    }

    pub fn set_page_size(&self, n: u64) {
        self.state.page_size.store(n, Ordering::SeqCst);
    }

    pub fn reset_counters(&self) {
        let c = &self.state.counters;
        for a in [
            &c.get_object,
            &c.head,
            &c.list,
            &c.other,
            &c.throttled,
            &c.body_bytes_written,
        ] {
            a.store(0, Ordering::SeqCst);
        }
    }
}

fn fxhash(b: &[u8]) -> u64 {
    b.iter().fold(0xcbf29ce484222325u64, |h, x| {
        (h ^ u64::from(*x)).wrapping_mul(0x100000001b3)
    })
}

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(if b[i] == b'+' { b' ' } else { b[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// S3's `encoding-type=url`: percent-encoding, `+` for a space, `/` kept.
fn url_encode_key(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

async fn handle(mut sock: TcpStream, st: &State) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = sock.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.len() > 64 * 1024 {
            return Ok(());
        }
    }
    let head = String::from_utf8_lossy(&buf).into_owned();
    let mut lines = head.split("\r\n");
    let req_line = lines.next().unwrap_or_default();
    let mut parts = req_line.split(' ');
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let mut headers = BTreeMap::new();
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let (path, query) = target.split_once('?').unwrap_or((target.as_str(), ""));
    let path = pct_decode(path.trim_start_matches('/'));
    let q: BTreeMap<String, String> = query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (pct_decode(k), pct_decode(v))
        })
        .collect();

    match method.as_str() {
        "HEAD" => {
            st.counters.head.fetch_add(1, Ordering::SeqCst);
            return respond(&mut sock, 405, &[], b"", st).await;
        }
        "GET" => {}
        _ => {
            st.counters.other.fetch_add(1, Ordering::SeqCst);
            return respond(&mut sock, 405, &[], b"", st).await;
        }
    }

    let json = st.json.lock().expect("lock").get(&path).cloned();
    if let Some((bearer, doc)) = json {
        st.counters.other.fetch_add(1, Ordering::SeqCst);
        let n = {
            let mut hits = st.json_hits.lock().expect("lock");
            let h = hits.entry(path.clone()).or_insert(0);
            *h += 1;
            *h - 1
        };
        let body = match doc {
            JsonDoc::Fixed(b) => b,
            JsonDoc::Dynamic(f) => f(n),
        };
        let ok = bearer.is_none_or(|b| {
            headers.get("authorization").map(String::as_str) == Some(&format!("Bearer {b}"))
        });
        return if ok {
            respond(
                &mut sock,
                200,
                &[("content-type", "application/json".into())],
                body.as_bytes(),
                st,
            )
            .await
        } else {
            respond(
                &mut sock,
                401,
                &[],
                b"{\"error\":{\"message\":\"unauthorized\"}}",
                st,
            )
            .await
        };
    }

    if q.get("list-type").map(String::as_str) == Some("2") {
        st.counters.list.fetch_add(1, Ordering::SeqCst);
        let delay = st.modes.list_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
        }
        let bucket = path.trim_end_matches('/');
        let prefix = q.get("prefix").cloned().unwrap_or_default();
        let start_after = q.get("continuation-token").cloned();
        let page = st.page_size.load(Ordering::SeqCst) as usize;
        let objs = st.objects.lock().expect("lock").clone();
        let full_prefix = format!("{bucket}/{prefix}");
        let delimiter = q.get("delimiter").cloned().filter(|d| !d.is_empty());
        let encode = q.get("encoding-type").map(String::as_str) == Some("url")
            && !st.modes.ignore_encoding_type.load(Ordering::SeqCst);
        let enc = |k: &str| {
            if encode {
                url_encode_key(k)
            } else {
                xml_escape(k)
            }
        };
        // Objects and (with a delimiter) common prefixes, in key order; the
        // continuation token is the last name returned.
        let mut items: Vec<(String, Option<&Obj>)> = Vec::new();
        for (k, o) in objs.iter().filter(|(k, _)| k.starts_with(&full_prefix)) {
            let key = &k[bucket.len() + 1..];
            let rest = &key[prefix.len()..];
            match delimiter
                .as_ref()
                .and_then(|d| rest.find(d.as_str()).map(|i| i + d.len()))
            {
                Some(end) => {
                    let p = format!("{prefix}{}", &rest[..end]);
                    if items.last().is_none_or(|(n, _)| n != &p) {
                        items.push((p, None));
                    }
                }
                None => items.push((key.to_string(), Some(o))),
            }
        }
        let matching: Vec<&(String, Option<&Obj>)> = items
            .iter()
            .filter(|(n, _)| start_after.as_ref().is_none_or(|s| n.as_str() > s.as_str()))
            .collect();
        let truncated = matching.len() > page;
        let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
        if encode {
            xml.push_str("<EncodingType>url</EncodingType>");
        }
        let mut last = None;
        for (name, o) in matching.iter().take(page) {
            match o {
                Some(o) => xml.push_str(&format!(
                    "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size></Contents>",
                    enc(name),
                    o.last_modified,
                    xml_escape(&o.etag),
                    o.data.len()
                )),
                None => xml.push_str(&format!(
                    "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                    enc(name)
                )),
            }
            last = Some(name.clone());
        }
        xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
        if truncated && let Some(l) = last {
            xml.push_str(&format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                xml_escape(&l)
            ));
        }
        xml.push_str("</ListBucketResult>");
        return respond(
            &mut sock,
            200,
            &[("Content-Type", "application/xml".into())],
            xml.as_bytes(),
            st,
        )
        .await;
    }

    st.counters.get_object.fetch_add(1, Ordering::SeqCst);
    let delay = st.modes.delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
    }
    let throttled = {
        let mut cur = st.modes.throttle_next.load(Ordering::SeqCst);
        loop {
            let Some(next) = cur.checked_sub(1) else {
                break false;
            };
            match st.modes.throttle_next.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break true,
                Err(actual) => cur = actual,
            }
        }
    };
    if throttled {
        st.counters.throttled.fetch_add(1, Ordering::SeqCst);
        let code = if st.modes.throttle_with_429.load(Ordering::SeqCst) {
            429
        } else {
            503
        };
        return respond(
            &mut sock,
            code,
            &[("Retry-After", "0".into())],
            b"<Error><Code>SlowDown</Code></Error>",
            st,
        )
        .await;
    }
    let obj = st.objects.lock().expect("lock").get(&path).cloned();
    let Some(obj) = obj else {
        return respond(
            &mut sock,
            404,
            &[],
            b"<Error><Code>NoSuchKey</Code></Error>",
            st,
        )
        .await;
    };
    if let Some(m) = headers.get("if-match")
        && m != &obj.etag
    {
        return respond(&mut sock, 412, &[], b"", st).await;
    }
    let len = obj.data.len() as u64;
    let etag_h = ("ETag", obj.etag.clone());
    if st.modes.ignore_range.load(Ordering::SeqCst) || !headers.contains_key("range") {
        return respond(&mut sock, 200, &[etag_h], &obj.data, st).await;
    }
    let range = headers["range"].trim_start_matches("bytes=").to_string();
    let (start, end) = if let Some(n) = range.strip_prefix('-') {
        let n: u64 = n.parse().unwrap_or(0);
        if len == 0 {
            return respond(
                &mut sock,
                416,
                &[("Content-Range", "bytes */0".into())],
                b"",
                st,
            )
            .await;
        }
        if n > len && st.modes.suffix_416_when_longer.load(Ordering::SeqCst) {
            return respond(
                &mut sock,
                416,
                &[("Content-Range", format!("bytes */{len}"))],
                b"",
                st,
            )
            .await;
        }
        (len.saturating_sub(n), len - 1)
    } else {
        let (a, b) = range.split_once('-').unwrap_or(("0", ""));
        let a: u64 = a.parse().unwrap_or(0);
        let b: u64 = if b.is_empty() {
            len.saturating_sub(1)
        } else {
            b.parse().unwrap_or(0)
        };
        if a >= len {
            return respond(
                &mut sock,
                416,
                &[("Content-Range", format!("bytes */{len}"))],
                b"",
                st,
            )
            .await;
        }
        (a, b.min(len - 1))
    };
    let body = obj.data.slice(start as usize..=end as usize);
    respond(
        &mut sock,
        206,
        &[
            etag_h,
            ("Content-Range", format!("bytes {start}-{end}/{len}")),
        ],
        &body,
        st,
    )
    .await
}

async fn respond(
    sock: &mut TcpStream,
    code: u16,
    headers: &[(&str, String)],
    body: &[u8],
    st: &State,
) -> std::io::Result<()> {
    let reason = match code {
        200 => "OK",
        206 => "Partial Content",
        404 => "Not Found",
        405 => "Method Not Allowed",
        412 => "Precondition Failed",
        416 => "Range Not Satisfiable",
        429 => "Too Many Requests",
        503 => "Slow Down",
        _ => "Status",
    };
    let mut head = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    sock.write_all(head.as_bytes()).await?;
    let mut body = body;
    if !body.is_empty() {
        let mut cur = st.modes.drop_body_next.load(Ordering::SeqCst);
        while let Some(next) = cur.checked_sub(1) {
            match st.modes.drop_body_next.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    let n = st.modes.drop_after_bytes.load(Ordering::SeqCst) as usize;
                    body = &body[..n.min(body.len().saturating_sub(1))];
                    break;
                }
                Err(actual) => cur = actual,
            }
        }
    }
    for chunk in body.chunks(16 * 1024) {
        if sock.write_all(chunk).await.is_err() {
            break;
        }
        st.counters
            .body_bytes_written
            .fetch_add(chunk.len() as u64, Ordering::SeqCst);
    }
    let _ = sock.shutdown().await;
    Ok(())
}
