//! Tables found through an Iceberg REST catalog.
//!
//! A table's `loadTable` URL —
//! `https://host/…/v1/{prefix}/namespaces/{namespace}/tables/{table}` — is
//! resolved to the table's location and its current metadata file with one
//! GET; the scan then reads the table as it reads any Iceberg table (as
//! with `--metadata`). The only authentication is a bearer token from
//! `CORECUT_CATALOG_TOKEN`. It is sent to the catalog and nowhere else, and
//! never stored.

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

/// Asks the catalog at `url` (a [`is_table_url`]) for the table.
pub async fn resolve(url: &str, token: Option<&str>) -> Result<Resolved> {
    const MAX_RESPONSE_BYTES: usize = 16 << 20;
    let shown = scrub(url);
    let client = crate::location::guard_client(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .user_agent(concat!("corecut/", env!("CARGO_PKG_VERSION"))),
    )
    .build()
    .map_err(CoreError::network)?;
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
                "loadTable response exceeds 16 MiB",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    let body: Json = serde_json::from_slice(&bytes).map_err(|e| {
        CoreError::corrupt("iceberg", &shown, format!("not a loadTable response: {e}"))
    })?;
    parse(&body).ok_or_else(|| {
        CoreError::corrupt("iceberg", &shown, "the response has no metadata-location")
    })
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
    if opts.metadata.is_none() {
        opts.metadata = Some(r.metadata);
    }
    // What the user set wins; an anonymous or profile scan keeps its keys.
    let st = &mut opts.store;
    if !st.anonymous && st.profile.is_none() && st.vended.is_none() {
        st.vended = r.store.credentials;
    }
    if st.endpoint.is_none() {
        // An untrusted caller (MCP) must not reach inside through the
        // catalog's answer either: an address literal skips DNS checks.
        if let Some(e) = &r.store.endpoint
            && crate::location::public_only()
            && crate::location::is_internal_http(e)
        {
            return Err(CoreError::AccessDenied(format!(
                "{}: the catalog points at an internal store",
                scrub(e)
            )));
        }
        st.endpoint = r.store.endpoint;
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
