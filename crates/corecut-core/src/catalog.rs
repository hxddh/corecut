//! Tables found through an Iceberg REST catalog.
//!
//! A table's `loadTable` URL —
//! `https://host/…/v1/{prefix}/namespaces/{namespace}/tables/{table}` — is
//! resolved to the table's location and its current metadata file with one
//! GET; the scan then reads the table as it reads any Iceberg table (as
//! with `--metadata`). The only authentication is a bearer token from
//! `CORECUT_CATALOG_TOKEN`. It is sent to the catalog and nowhere else, and
//! never written anywhere: it stays in memory for the scan, to fetch fresh
//! vended credentials (the table's `/credentials` endpoint when the catalog
//! advertises it in `/v1/config`, else `loadTable` again) before the first
//! ones expire.

use std::collections::BTreeSet;
use std::time::Duration;

use serde_json::Value as Json;

use crate::error::{CoreError, Result};
use crate::redact::scrub;

/// The environment variable that holds the catalog's bearer token.
pub const TOKEN_ENV: &str = "CORECUT_CATALOG_TOKEN";

/// What a catalog said about a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    /// The table's root location (`s3://…`, a path…).
    pub location: String,
    /// Its current metadata file.
    pub metadata: String,
    /// What the catalog says to read the table with: vended keys, its
    /// store's endpoint and region (`config` / `storage-credentials`).
    pub store: VendedStore,
}

/// How a catalog says to reach a table's files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VendedStore {
    pub credentials: Option<crate::probe::creds::Credentials>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub path_style: Option<bool>,
}

/// Whether `uri` is a REST catalog's `loadTable` URL.
pub fn is_table_url(uri: &str) -> bool {
    let Ok(u) = url::Url::parse(uri.trim()) else {
        return false;
    };
    if !matches!(u.scheme(), "http" | "https") {
        return false;
    }
    let segs: Vec<&str> = u.path().trim_end_matches('/').split('/').collect();
    let n = segs.len();
    n >= 5
        && segs[n - 2] == "tables"
        && segs[n - 4] == "namespaces"
        && !segs[n - 1].is_empty()
        && !segs[n - 3].is_empty()
        && segs[..n - 4].contains(&"v1")
}

/// Whether `uri` names a REST catalog's namespaces, all
/// (`…/v1/{prefix}/namespaces`) or one (`…/namespaces/{namespace}`).
pub fn is_list_url(uri: &str) -> bool {
    list_url(uri).is_some()
}

/// The URL of all namespaces, and the one asked for.
fn list_url(uri: &str) -> Option<(url::Url, Vec<String>)> {
    let mut u = url::Url::parse(uri.trim()).ok()?;
    if !matches!(u.scheme(), "http" | "https") {
        return None;
    }
    let path = u.path().trim_end_matches('/').to_string();
    let segs: Vec<&str> = path.split('/').collect();
    let n = segs.len();
    let (at, one) = match segs[..] {
        [.., "namespaces"] => (n - 1, None),
        [.., "namespaces", ns] => (n - 2, Some(ns)),
        [.., "namespaces", ns, "tables"] => (n - 3, Some(ns)),
        _ => return None,
    };
    if !segs[..at].contains(&"v1") {
        return None;
    }
    let ns = one.map_or(Vec::new(), |s| {
        percent_encoding::percent_decode_str(s)
            .decode_utf8_lossy()
            .split('\u{1f}')
            .map(str::to_string)
            .collect()
    });
    u.set_path(&segs[..=at].join("/"));
    u.set_query(None);
    u.set_fragment(None);
    Some((u, ns))
}

/// Every page of a catalog's list, the arrays under `field` together.
async fn pages(
    client: &reqwest::Client,
    url: &url::Url,
    token: Option<&str>,
    field: &str,
    cx: &crate::probe::ProbeCx,
) -> Result<Vec<Json>> {
    let mut all = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut at = url.clone();
    loop {
        cx.check_cancel()?;
        let mut body = get_json(client, at.as_str(), token).await?;
        let Some(Json::Array(items)) = body.get_mut(field).map(Json::take) else {
            return Err(CoreError::corrupt(
                "iceberg",
                &scrub(url.as_str()),
                format!("the response has no {field}"),
            ));
        };
        all.extend(items);
        let next = body.get("next-page-token").and_then(Json::as_str);
        let Some(next) = next.filter(|t| !t.is_empty()) else {
            return Ok(all);
        };
        if !seen.insert(next.to_string()) {
            return Err(CoreError::corrupt(
                "iceberg",
                &scrub(url.as_str()),
                "the catalog's pages repeat",
            ));
        }
        at = url.clone();
        at.query_pairs_mut().append_pair("pageToken", next);
    }
}

/// The `loadTable` URLs of every table in the catalog or namespace at `uri`
/// (a [`is_list_url`]), namespaces inside it included; and the namespaces
/// that could not be listed.
pub async fn tables(
    uri: &str,
    token: Option<&str>,
    cx: &crate::probe::ProbeCx,
) -> Result<(Vec<String>, Vec<(String, CoreError)>)> {
    let Some((root, start)) = list_url(uri) else {
        return Err(CoreError::InvalidArgument(format!(
            "{} does not name a catalog's namespaces",
            scrub(uri)
        )));
    };
    let client = catalog_client()?;
    let below = |more: &[&str]| {
        let mut u = root.clone();
        if let Ok(mut p) = u.path_segments_mut() {
            p.extend(more);
        }
        u
    };
    let names = |v: &Json| -> Option<Vec<String>> {
        v.as_array()?
            .iter()
            .map(|s| s.as_str().map(str::to_string))
            .collect()
    };
    let (mut found, mut unread) = (BTreeSet::new(), Vec::new());
    let mut seen = BTreeSet::from([start.clone()]);
    let mut todo = vec![start.clone()];
    while let Some(ns) = todo.pop() {
        let joined = ns.join("\u{1f}");
        let mut children = root.clone();
        if !ns.is_empty() {
            children.query_pairs_mut().append_pair("parent", &joined);
            let url = below(&[&joined, "tables"]);
            match pages(&client, &url, token, "identifiers", cx).await {
                Ok(ids) => {
                    for name in ids.iter().filter_map(|i| i.get("name")?.as_str()) {
                        found.insert(below(&[&joined, "tables", name]).to_string());
                    }
                }
                // What was asked for must be there.
                Err(e) if ns == start => return Err(e),
                Err(e @ CoreError::Cancelled) => return Err(e),
                Err(e) => unread.push((below(&[&joined]).to_string(), e)),
            }
        }
        match pages(&client, &children, token, "namespaces", cx).await {
            Ok(all) => todo.extend(
                all.iter()
                    .filter_map(names)
                    .filter(|n| !n.is_empty() && seen.insert(n.clone())),
            ),
            // A catalog whose namespaces hold no others.
            Err(CoreError::NotFound(_)) if !ns.is_empty() => {}
            Err(e) if ns.is_empty() => return Err(e),
            Err(e @ CoreError::Cancelled) => return Err(e),
            Err(e) => unread.push((below(&[&joined]).to_string(), e)),
        }
    }
    Ok((found.into_iter().collect(), unread))
}

fn catalog_client() -> Result<reqwest::Client> {
    crate::location::guard_client(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .user_agent(concat!("corecut/", env!("CARGO_PKG_VERSION"))),
    )
    .build()
    .map_err(CoreError::network)
}

/// GET `url` from the catalog as JSON (asking for vended credentials).
async fn get_json(client: &reqwest::Client, url: &str, token: Option<&str>) -> Result<Json> {
    const MAX_RESPONSE_BYTES: usize = 16 << 20;
    let shown = scrub(url);
    let trimmed_token = token.map(str::trim).filter(|t| !t.is_empty());
    // A bearer token never goes out in clear text, except to this machine.
    if trimmed_token.is_some()
        && let Ok(u) = url::Url::parse(url.trim())
        && u.scheme() == "http"
        && !matches!(u.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
    {
        return Err(CoreError::InvalidArgument(format!(
            "{shown}: the catalog token is only sent over https"
        )));
    }
    // Ask for vended credentials: a catalog that has none ignores it.
    let mut req = client
        .get(url.trim())
        .header("Accept", "application/json")
        .header("X-Iceberg-Access-Delegation", "vended-credentials");
    if let Some(t) = trimmed_token {
        req = req.bearer_auth(t);
    }
    let mut resp = req.send().await.map_err(CoreError::network)?;
    let status = resp.status().as_u16();
    match status {
        200..=299 => {}
        401 | 403 => {
            let hint = if trimmed_token.is_some() {
                "the catalog refused the token"
            } else {
                "the catalog needs a token: set CORECUT_CATALOG_TOKEN"
            };
            return Err(CoreError::AccessDenied(format!("{shown} ({hint})")));
        }
        404 => return Err(CoreError::NotFound(format!("{shown} (no such table)"))),
        _ => return Err(CoreError::Http { status, key: shown }),
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(CoreError::network)? {
        if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(CoreError::corrupt(
                "iceberg",
                &shown,
                "catalog response exceeds 16 MiB",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|e| {
        CoreError::corrupt(
            "iceberg",
            &shown,
            format!("not a JSON catalog response: {e}"),
        )
    })
}

/// Asks the catalog at `url` (a [`is_table_url`]) for the table.
pub async fn resolve(url: &str, token: Option<&str>) -> Result<Resolved> {
    let shown = scrub(url);
    let body = get_json(&catalog_client()?, url, token).await?;
    parse(&body).ok_or_else(|| {
        CoreError::corrupt("iceberg", &shown, "the response has no metadata-location")
    })
}

/// The REST spec's name of the table credentials endpoint, as `/v1/config`
/// lists it in `endpoints`.
const CREDENTIALS_ENDPOINT: &str =
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials";

/// `…/v1/config` for a table URL: the catalog's root is the path up to the
/// last `v1` before `namespaces`.
fn config_url(table_url: &str) -> Option<String> {
    let mut u = url::Url::parse(table_url.trim()).ok()?;
    let segs: Vec<String> = u
        .path()
        .trim_end_matches('/')
        .split('/')
        .map(str::to_string)
        .collect();
    let n = segs.len();
    let v1 = segs[..n.checked_sub(4)?].iter().rposition(|s| s == "v1")?;
    let path = format!("{}/config", segs[..=v1].join("/"));
    u.set_path(&path);
    u.set_query(None);
    Some(u.to_string())
}

/// Fetches fresh vended credentials for one table from its catalog.
struct CatalogRefresh {
    url: String,
    token: Option<String>,
    location: String,
    /// Whether the catalog advertises the credentials endpoint (asked once).
    has_credentials_endpoint: tokio::sync::OnceCell<bool>,
}

impl CatalogRefresh {
    async fn advertises_credentials(&self, client: &reqwest::Client) -> bool {
        *self
            .has_credentials_endpoint
            .get_or_init(|| async {
                let Some(cfg) = config_url(&self.url) else {
                    return false;
                };
                get_json(client, &cfg, self.token.as_deref())
                    .await
                    .ok()
                    .and_then(|b| b.get("endpoints").and_then(Json::as_array).cloned())
                    .is_some_and(|eps| {
                        eps.iter()
                            .any(|e| e.as_str().map(str::trim) == Some(CREDENTIALS_ENDPOINT))
                    })
            })
            .await
    }
}

#[async_trait::async_trait]
impl crate::probe::creds::CredentialSource for CatalogRefresh {
    async fn fetch(&self) -> Result<crate::probe::creds::Credentials> {
        let client = catalog_client()?;
        if self.advertises_credentials(&client).await {
            let creds_url = format!("{}/credentials", self.url.trim().trim_end_matches('/'));
            if let Ok(body) = get_json(&client, &creds_url, self.token.as_deref()).await
                && let Some(c) = vended(&body, &self.location).credentials
            {
                return Ok(c);
            }
        }
        let body = get_json(&client, &self.url, self.token.as_deref()).await?;
        parse(&body)
            .and_then(|r| r.store.credentials)
            .ok_or_else(|| {
                CoreError::Credentials(format!(
                    "{}: the catalog vended no new credentials",
                    scrub(&self.url)
                ))
            })
    }
}

/// The location and metadata file of a `loadTable` response.
fn parse(body: &Json) -> Option<Resolved> {
    let metadata = body
        .get("metadata-location")?
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_string();
    let location = body
        .get("metadata")
        .and_then(|m| m.get("location"))
        .and_then(Json::as_str)
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        // Without one, the table is the folder above `metadata/`.
        .or_else(|| {
            let (dir, _) = metadata.rsplit_once(['/', '\\'])?;
            Some(
                dir.strip_suffix("/metadata")
                    .or_else(|| dir.strip_suffix("\\metadata"))
                    .unwrap_or(dir)
                    .to_string(),
            )
        })?;
    let store = vended(body, &location);
    Some(Resolved {
        location,
        metadata,
        store,
    })
}

/// The table's `config` (or the `storage-credentials` entry whose prefix
/// covers its location, the longest) as connection settings.
fn vended(body: &Json, location: &str) -> VendedStore {
    let creds = body
        .get("storage-credentials")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let prefix = c.get("prefix").and_then(Json::as_str)?;
            let config = c.get("config")?;
            location
                .starts_with(prefix)
                .then_some((prefix.len(), config))
        })
        .max_by_key(|(n, _)| *n)
        .map(|(_, c)| c);
    let from = |k: &str| {
        creds
            .and_then(|c| c.get(k))
            .or_else(|| body.get("config").and_then(|c| c.get(k)))
            .and_then(Json::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    };
    let credentials = from("s3.access-key-id")
        .zip(from("s3.secret-access-key"))
        .map(
            |(access_key, secret_key)| crate::probe::creds::Credentials {
                access_key,
                secret_key,
                session_token: from("s3.session-token"),
                expires_at_ms: from("s3.session-token-expires-at-ms").and_then(|v| v.parse().ok()),
            },
        );
    VendedStore {
        credentials,
        endpoint: from("s3.endpoint"),
        region: from("client.region").or_else(|| from("s3.region")),
        path_style: from("s3.path-style-access").map(|v| v.eq_ignore_ascii_case("true")),
    }
}

/// The catalog token from `CORECUT_CATALOG_TOKEN`, if set.
pub fn token_from_env() -> Option<String> {
    std::env::var(TOKEN_ENV)
        .ok()
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
}

/// Whether `u` is AWS's own S3: where the user's keys go anyway.
fn is_aws_host(u: &url::Url) -> bool {
    u.host_str().is_some_and(|h| {
        h == "amazonaws.com" || h.ends_with(".amazonaws.com") || h.ends_with(".amazonaws.com.cn")
    })
}

/// Whether the user named an endpoint in the environment, as the reader
/// takes it.
fn endpoint_in_env() -> bool {
    ["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"]
        .iter()
        .any(|k| std::env::var(k).is_ok_and(|v| !v.is_empty()))
}

/// The location to scan for `uri`: a catalog URL becomes its table's
/// location, and `opts.metadata` its current metadata file (unless one was
/// given); any other `uri` is parsed as it is.
pub async fn locate(
    uri: &str,
    token: Option<&str>,
    opts: &mut crate::scan::ScanOptions,
) -> Result<crate::location::Location> {
    if !is_table_url(uri) {
        return crate::location::Location::parse(uri);
    }
    let r = resolve(uri, token).await?;
    let refresh = CatalogRefresh {
        url: uri.trim().to_string(),
        token: token
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(str::to_string),
        location: r.location.clone(),
        has_credentials_endpoint: tokio::sync::OnceCell::new(),
    };
    let mut vended_here = false;
    if opts.metadata.is_none() {
        opts.metadata = Some(r.metadata);
    }
    // What the user set wins; an anonymous or profile scan keeps its keys.
    let st = &mut opts.store;
    if !st.anonymous
        && st.profile.is_none()
        && st.vended.is_none()
        && let Some(c) = r.store.credentials
    {
        st.vended = Some(crate::probe::creds::Vended::refreshing(c, refresh));
        vended_here = true;
    }
    if st.endpoint.is_none()
        && let Some(e) = r.store.endpoint
    {
        // One parse, checked and used. An untrusted caller (MCP) must not
        // reach inside through the catalog's answer either: an address
        // literal skips DNS checks.
        let u = crate::location::parse_endpoint(&e)?;
        if crate::location::public_only() && crate::location::is_internal_http(&u) {
            return Err(CoreError::AccessDenied(format!(
                "{}: the catalog points at an internal store",
                scrub(&e)
            )));
        }
        // The catalog's store gets the catalog's keys or none: the user's
        // own keys go only where the user (or AWS) says.
        if st.anonymous || vended_here {
            st.endpoint = Some(u.to_string());
        } else if !is_aws_host(&u) && !endpoint_in_env() {
            return Err(CoreError::Credentials(format!(
                "the catalog names the store {} but vends no keys for it, and your own AWS keys are not sent where a catalog says; pass --endpoint {} to use them there, or --no-sign for unsigned requests",
                scrub(&e),
                scrub(&e)
            )));
        }
    }
    if st.region.is_none() {
        st.region = r.store.region;
    }
    if let Some(p) = r.store.path_style {
        st.path_style |= p;
    }
    let loc = opts
        .rewrite_prefixes
        .iter()
        .find_map(|(from, to)| {
            r.location
                .strip_prefix(from.as_str())
                .map(|rest| format!("{to}{rest}"))
        })
        .unwrap_or(r.location);
    crate::location::Location::parse(&loc)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_urls() {
        let l = |u: &str| list_url(u).map(|(u, ns)| (u.to_string(), ns));
        let all = "https://h/api/catalog/v1/wh/namespaces";
        assert_eq!(l(&format!("{all}/?x=1")), Some((all.into(), vec![])));
        for end in ["", "/", "/tables"] {
            assert_eq!(
                l(&format!("{all}/a%1Fb%20c{end}")),
                Some((all.into(), vec!["a".into(), "b c".into()]))
            );
        }
        for no in [
            "https://h/v1/namespaces/db/tables/t",
            "https://h/namespaces",
            "https://h/v1/wh",
            "s3://b/v1/namespaces",
        ] {
            assert!(!is_list_url(no), "{no}");
        }
    }

    #[test]
    fn vended_credentials_prefer_the_longest_matching_prefix() {
        let body = serde_json::json!({
            "metadata-location": "s3://b/db/t/metadata/v3.metadata.json",
            "metadata": {"location": "s3://b/db/t"},
            "config": {"s3.access-key-id": "A0", "s3.secret-access-key": "S0", "client.region": "eu-west-1"},
            "storage-credentials": [
                {"prefix": "s3://b/", "config": {"s3.access-key-id": "A1", "s3.secret-access-key": "S1"}},
                {"prefix": "s3://b/db/t", "config": {"s3.access-key-id": "A2", "s3.secret-access-key": "S2", "s3.session-token": "T2"}},
                {"prefix": "s3://other/", "config": {"s3.access-key-id": "A3", "s3.secret-access-key": "S3"}}
            ]
        });
        let r = parse(&body).unwrap();
        let c = r.store.credentials.unwrap();
        assert_eq!(
            (c.access_key.as_str(), c.session_token.as_deref()),
            ("A2", Some("T2"))
        );
        assert_eq!(r.store.region.as_deref(), Some("eu-west-1"));
        // Without any, nothing is vended.
        let bare = serde_json::json!({"metadata-location": "s3://b/t/metadata/v1.metadata.json"});
        assert_eq!(parse(&bare).unwrap().store, VendedStore::default());
    }

    #[test]
    fn table_urls() {
        for ok in [
            "https://cat.example.com/api/catalog/v1/wh/namespaces/sales/tables/orders",
            "http://localhost:8181/v1/namespaces/db/tables/t",
            "https://h/iceberg/v1/prefix/namespaces/a%1Fb/tables/t/",
        ] {
            assert!(is_table_url(ok), "{ok}");
        }
        for no in [
            "https://h/data/part-0.parquet",
            "https://h/v1/namespaces/db",
            "https://h/namespaces/db/tables/t",
            "s3://b/v1/namespaces/db/tables/t",
            "/local/v1/namespaces/db/tables/t",
        ] {
            assert!(!is_table_url(no), "{no}");
        }
    }

    #[test]
    fn responses() {
        let r = parse(&serde_json::json!({
            "metadata-location": "s3://b/t/metadata/00003-x.metadata.json",
            "metadata": {"location": "s3://b/t/"}
        }))
        .unwrap();
        assert_eq!(r.location, "s3://b/t");
        assert_eq!(r.metadata, "s3://b/t/metadata/00003-x.metadata.json");
        let r = parse(&serde_json::json!({
            "metadata-location": "s3://b/t/metadata/v3.metadata.json"
        }))
        .unwrap();
        assert_eq!(r.location, "s3://b/t");
        assert!(parse(&serde_json::json!({"metadata": {}})).is_none());
    }
}
