//! Dataset location parsing.
//!
//! Local paths, including Windows drive-letter (`C:\x`, `C:/x`), UNC
//! (`\\server\share`) and verbatim (`\\?\C:\x`) forms, are recognised before
//! any URL parsing so that `C:` is never taken for a URL scheme.

use std::fmt;
use std::path::{Path, PathBuf};

pub use url::Url;

use crate::error::{CoreError, Result};
use crate::redact::scrub;

/// Where a dataset lives.
#[derive(Clone, PartialEq, Eq)]
pub enum Location {
    /// A local file or directory (absolute).
    Local(PathBuf),
    /// An S3 or S3-compatible bucket and key prefix (no leading `/`).
    S3 { bucket: String, key: String },
    /// A Google Cloud Storage bucket and object prefix: `gs://bucket/path`.
    Gcs { bucket: String, key: String },
    /// An Azure Blob Storage or Data Lake container and path:
    /// `abfss://container@account.dfs.core.windows.net/path`.
    Azure {
        account: String,
        /// The cloud the account is in (`core.windows.net`).
        suffix: String,
        container: String,
        key: String,
    },
    /// A single HTTP(S) object. No listing is possible.
    Https(Url),
    /// A directory or file of a Hugging Face dataset repository:
    /// `hf://datasets/owner/name[@revision]/path`.
    Hf {
        /// `owner/name`.
        repo: String,
        revision: String,
        key: String,
    },
}

/// Whether `s` can be one part of a Hugging Face repository's name or its
/// revision: it goes into a URL as it is.
fn is_hf_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 200
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        && s != "."
}

fn parse_hf(rest: &str, whole: &str) -> Result<Location> {
    let bad = |why: &str| {
        CoreError::InvalidUri(format!(
            "`{}`: {why} (hf://datasets/owner/name[@revision]/path)",
            scrub(whole)
        ))
    };
    let mut parts = rest.trim_start_matches('/').splitn(4, '/');
    if parts.next() != Some("datasets") {
        return Err(bad("only dataset repositories can be read"));
    }
    let (Some(owner), Some(name)) = (parts.next(), parts.next()) else {
        return Err(bad("expected an owner and a name"));
    };
    let (name, revision) = name.split_once('@').unwrap_or((name, "main"));
    // `refs/convert/parquet` is written with its slashes encoded.
    let revision = revision.replace("%2F", "/").replace("%2f", "/");
    if !is_hf_name(owner) || !is_hf_name(name) || !revision.split('/').all(is_hf_name) {
        return Err(bad("not a repository name"));
    }
    let key = parts.next().unwrap_or("").trim_matches('/');
    if key.split('/').any(|p| p == ".." || p == ".") {
        return Err(bad("the path leaves the repository"));
    }
    Ok(Location::Hf {
        repo: format!("{owner}/{name}"),
        revision,
        key: key.to_string(),
    })
}

/// The Azure clouds an account can be in: a host name of any other suffix
/// is not sent a token.
const AZURE_SUFFIXES: [&str; 3] = [
    "core.windows.net",
    "core.chinacloudapi.cn",
    "core.usgovcloudapi.net",
];

fn is_azure_name(s: &str, dash: bool) -> bool {
    (1..=63).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || dash && b == b'-')
        && !s.starts_with('-')
}

/// An address on Azure: `abfss://container@account.dfs.<suffix>/path` (also
/// `abfs`, `wasb`, `wasbs`) or `az://container/path`, whose account is the
/// one AZURE_STORAGE_ACCOUNT names.
fn parse_azure(rest: &str, short: bool, whole: &str) -> Result<Location> {
    let bad = |why: &str| {
        CoreError::InvalidUri(format!(
            "`{}`: {why} (abfss://container@account.dfs.core.windows.net/path)",
            scrub(whole)
        ))
    };
    let (host, key) = rest.split_once('/').unwrap_or((rest, ""));
    let (container, account, suffix) = if let Some((c, h)) = host.split_once('@') {
        let h = h.to_ascii_lowercase();
        let (a, at) = h.split_once('.').ok_or_else(|| bad("no account"))?;
        let suffix = at
            .strip_prefix("dfs.")
            .or_else(|| at.strip_prefix("blob."))
            .filter(|s| AZURE_SUFFIXES.contains(s))
            .ok_or_else(|| bad("not an Azure storage host"))?;
        (c, a.to_string(), suffix.to_string())
    } else if short {
        let a = std::env::var("AZURE_STORAGE_ACCOUNT")
            .or_else(|_| std::env::var("AZURE_STORAGE_ACCOUNT_NAME"))
            .map_err(|_| bad("set AZURE_STORAGE_ACCOUNT, or write the account in the address"))?;
        (host, a, AZURE_SUFFIXES[0].to_string())
    } else {
        return Err(bad("no container"));
    };
    let special = matches!(container, "$web" | "$root");
    if !(special || is_azure_name(container, true)) || !is_azure_name(&account, false) {
        return Err(bad("not a container and an account name"));
    }
    Ok(Location::Azure {
        account,
        suffix,
        container: container.to_string(),
        key: key.trim_start_matches('/').to_string(),
    })
}

impl fmt::Debug for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Location({})", self.display_safe())
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display_safe())
    }
}

/// True for `C:\…`, `C:/…` and a bare `C:`.
pub fn is_windows_drive_path(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2
        && b[0].is_ascii_alphabetic()
        && b[1] == b':'
        && (b.len() == 2 || b[2] == b'\\' || b[2] == b'/')
}

/// True for UNC (`\\server\share`, `//server/share`) and verbatim (`\\?\…`) paths.
pub fn is_windows_unc_path(s: &str) -> bool {
    s.starts_with("\\\\") || (s.starts_with("//") && !s.starts_with("///"))
}

/// Whether `s` can be a bucket: letters, digits, `.`, `-` and `_`, as S3 and
/// the stores that copy it allow (capitals and `_` in old buckets only). The
/// name becomes part of a host name: `%2E`, `:` or `@` in it would send
/// signed requests to another host.
pub fn is_bucket_name(s: &str) -> bool {
    let alnum = |b: Option<&u8>| b.is_some_and(u8::is_ascii_alphanumeric);
    s.len() <= 255
        && alnum(s.as_bytes().first())
        && s.as_bytes()
            .last()
            .is_some_and(|b| *b == b'_' || b.is_ascii_alphanumeric())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        && !s.contains("..")
        && s.parse::<std::net::Ipv4Addr>().is_err()
}

/// An S3 endpoint as written by a user, an agent or a catalog: an http(s)
/// URL of a host, and nothing that could hide where requests go. The one
/// parse that is both checked and used.
pub fn parse_endpoint(s: &str) -> Result<Url> {
    let bad = |why: &str| CoreError::InvalidUri(format!("endpoint `{}`: {why}", scrub(s)));
    let s = s.trim();
    let lower = s.to_ascii_lowercase();
    // `http:127.0.0.1` parses as a URL of that host: only the plain form.
    if !lower.starts_with("http://") && !lower.starts_with("https://") {
        return Err(bad("must start with https:// or http://"));
    }
    let u = url::Url::parse(s).map_err(|e| bad(&e.to_string()))?;
    if u.host_str().is_none_or(str::is_empty) {
        return Err(bad("has no host"));
    }
    if !u.username().is_empty() || u.password().is_some() {
        return Err(bad("must not hold a user name or password"));
    }
    if u.query().is_some() || u.fragment().is_some() {
        return Err(bad("must not hold a query"));
    }
    Ok(u)
}

impl Location {
    /// Parse a user-supplied location string.
    pub fn parse(input: &str) -> Result<Self> {
        let s = input.trim();
        if s.is_empty() {
            return Err(CoreError::InvalidUri("empty location".into()));
        }
        if is_windows_drive_path(s) || is_windows_unc_path(s) {
            return Ok(Self::Local(PathBuf::from(s)));
        }
        let lower = s.to_ascii_lowercase();
        // Hadoop's `s3a://` and legacy `s3n://` name the same objects.
        for scheme in ["s3://", "s3a://", "s3n://"] {
            if lower.starts_with(scheme) {
                let rest = &s[scheme.len()..];
                let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
                if bucket.is_empty() {
                    return Err(CoreError::InvalidUri(format!(
                        "missing bucket in {}",
                        scrub(s)
                    )));
                }
                if !is_bucket_name(bucket) {
                    return Err(CoreError::InvalidUri(format!(
                        "`{}` is not an S3 bucket name",
                        scrub(bucket)
                    )));
                }
                return Ok(Self::S3 {
                    bucket: bucket.to_string(),
                    key: key.trim_start_matches('/').to_string(),
                });
            }
        }
        for scheme in ["gs://", "gcs://"] {
            if lower.starts_with(scheme) {
                let rest = &s[scheme.len()..];
                let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
                if !is_bucket_name(bucket) {
                    return Err(CoreError::InvalidUri(format!(
                        "`{}` is not a Google Cloud Storage bucket name",
                        scrub(bucket)
                    )));
                }
                return Ok(Self::Gcs {
                    bucket: bucket.to_string(),
                    key: key.trim_start_matches('/').to_string(),
                });
            }
        }
        for scheme in ["abfss://", "abfs://", "wasbs://", "wasb://"] {
            if lower.starts_with(scheme) {
                return parse_azure(&s[scheme.len()..], false, s);
            }
        }
        for scheme in ["az://", "azure://"] {
            if lower.starts_with(scheme) {
                return parse_azure(&s[scheme.len()..], true, s);
            }
        }
        if lower.starts_with("https://") || lower.starts_with("http://") {
            let url =
                url::Url::parse(s).map_err(|e| CoreError::InvalidUri(scrub(&e.to_string())))?;
            return Ok(Self::Https(url));
        }
        if lower.starts_with("hf://") {
            return parse_hf(&s["hf://".len()..], s);
        }
        if lower.starts_with("file:") {
            return Ok(Self::Local(file_uri_to_path(s)?));
        }
        if let Some(pos) = s.find("://") {
            let scheme = &s[..pos];
            if scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-')
            {
                return Err(CoreError::Unsupported(format!(
                    "scheme `{scheme}` (supported: local paths, file://, s3://, gs://, abfss://, https://, hf://)"
                )));
            }
        }
        let path = PathBuf::from(s);
        let abs = std::path::absolute(&path).map_err(|e| CoreError::io(s, e))?;
        Ok(Self::Local(abs))
    }

    /// Location rendered without credentials or query strings.
    pub fn display_safe(&self) -> String {
        match self {
            Self::Local(p) => p.display().to_string(),
            Self::S3 { bucket, key } => scrub(&format!("s3://{bucket}/{key}")),
            Self::Gcs { bucket, key } => scrub(&format!("gs://{bucket}/{key}")),
            Self::Azure {
                account,
                suffix,
                container,
                key,
            } => scrub(&format!("abfss://{container}@{account}.dfs.{suffix}/{key}")),
            Self::Https(u) => scrub(u.as_str()),
            Self::Hf {
                repo,
                revision,
                key,
            } => {
                let at = if revision == "main" {
                    String::new()
                } else {
                    format!("@{}", revision.replace('/', "%2F"))
                };
                scrub(&format!("hf://datasets/{repo}{at}/{key}"))
            }
        }
    }

    /// Root key used by the reader for this location (see [`crate::probe`]).
    pub fn root_key(&self) -> String {
        match self {
            Self::Local(p) => path_to_key(p),
            Self::S3 { key, .. }
            | Self::Gcs { key, .. }
            | Self::Azure { key, .. }
            | Self::Hf { key, .. } => key.clone(),
            Self::Https(u) => u.path().to_string(),
        }
    }

    /// The key prefix of a store that is listed by prefix; `None` for local
    /// paths and single HTTPS objects.
    pub fn store_key(&self) -> Option<&str> {
        match self {
            Self::S3 { key, .. }
            | Self::Gcs { key, .. }
            | Self::Azure { key, .. }
            | Self::Hf { key, .. } => Some(key),
            Self::Local(_) | Self::Https(_) => None,
        }
    }

    /// The directory `rel` below this one (`""`: this one).
    #[must_use]
    pub fn below(&self, rel: &str) -> Self {
        let mut l = self.clone();
        match &mut l {
            _ if rel.is_empty() => {}
            Self::Local(p) => p.push(rel),
            Self::S3 { key, .. }
            | Self::Gcs { key, .. }
            | Self::Azure { key, .. }
            | Self::Hf { key, .. } => *key = join_key(key, rel),
            Self::Https(_) => {}
        }
        l
    }

    /// Map an absolute URI found inside table metadata (Iceberg paths, Lance
    /// base paths) into this location's key space. Returns `None` when the URI
    /// points at a different store. The path is taken as written: Iceberg
    /// records names literally (`k=a%20b` is a directory of that name);
    /// Delta, whose paths are URI-encoded, decodes the result itself.
    pub fn resolve_uri(&self, uri: &str) -> Option<String> {
        match self {
            Self::Local(_) => {
                if uri.to_ascii_lowercase().starts_with("file:") {
                    file_path(uri, false).ok().map(|p| path_to_key(&p))
                } else if uri.contains("://") && !is_windows_drive_path(uri) {
                    None
                } else {
                    Some(path_to_key(Path::new(uri)))
                }
            }
            Self::S3 { bucket, .. } => match Location::parse(uri).ok()? {
                Self::S3 { bucket: b, key } if &b == bucket => Some(key),
                _ => None,
            },
            Self::Gcs { bucket, .. } => match Location::parse(uri).ok()? {
                Self::Gcs { bucket: b, key } if &b == bucket => Some(key),
                _ => None,
            },
            Self::Azure {
                account, container, ..
            } => match Location::parse(uri).ok()? {
                Self::Azure {
                    account: a,
                    container: c,
                    key,
                    ..
                } if &a == account && &c == container => Some(key),
                _ => None,
            },
            Self::Hf { repo, revision, .. } => match Location::parse(uri).ok()? {
                Self::Hf {
                    repo: r,
                    revision: v,
                    key,
                } if r == *repo && v == *revision => Some(key),
                _ => None,
            },
            Self::Https(_) => None,
        }
    }
}

/// Convert `file:` URIs (`file:/x`, `file:///x`, `file:///C:/x`, `file://host/share`) to paths.
/// The path is percent-decoded and ends at a `?` or `#`, as in any URI.
pub fn file_uri_to_path(uri: &str) -> Result<PathBuf> {
    file_path(uri, true)
}

fn file_path(uri: &str, encoded: bool) -> Result<PathBuf> {
    let Some(rest) = uri
        .get(..5)
        .filter(|p| p.eq_ignore_ascii_case("file:"))
        .map(|_| &uri[5..])
    else {
        return Err(CoreError::InvalidUri(scrub(uri)));
    };
    let rest = if encoded {
        rest.split(['?', '#']).next().unwrap_or(rest)
    } else {
        rest
    };
    let decode = |s: &str| -> Result<String> {
        if !encoded {
            return Ok(s.to_string());
        }
        percent_encoding::percent_decode_str(s)
            .decode_utf8()
            .map(|c| c.into_owned())
            .map_err(|e| CoreError::InvalidUri(e.to_string()))
    };
    let path = if let Some(stripped) = rest.strip_prefix("///") {
        let dec = decode(stripped)?;
        if is_windows_drive_path(&dec) {
            dec
        } else {
            format!("/{dec}")
        }
    } else if let Some(stripped) = rest.strip_prefix("//") {
        // file://host/share/... (UNC) or file://localhost/x
        match stripped.split_once('/') {
            Some((host, p)) if host.is_empty() || host.eq_ignore_ascii_case("localhost") => {
                let dec = decode(p)?;
                if is_windows_drive_path(&dec) {
                    dec
                } else {
                    format!("/{dec}")
                }
            }
            Some((host, p)) => {
                let dec = decode(p)?;
                format!("\\\\{host}\\{}", dec.replace('/', "\\"))
            }
            None => {
                return Err(CoreError::InvalidUri(scrub(uri)));
            }
        }
    } else {
        let dec = decode(rest)?;
        if let Some(after_slash) = dec.strip_prefix('/')
            && is_windows_drive_path(after_slash)
        {
            after_slash.to_string()
        } else {
            dec
        }
    };
    Ok(PathBuf::from(path))
}

/// Keys for local paths use `/` separators on every platform; Windows accepts them.
pub fn path_to_key(p: &Path) -> String {
    let s = p.to_string_lossy();
    if cfg!(windows) {
        s.replace('\\', "/")
    } else {
        s.into_owned()
    }
}

/// Collapse runs of `/` in `s` after byte `from` into one.
fn collapse_slashes(s: &str, from: usize) -> std::borrow::Cow<'_, str> {
    let tail = &s[from..];
    if !tail.contains("//") {
        return std::borrow::Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len());
    out.push_str(&s[..from]);
    let mut prev = false;
    for c in tail.chars() {
        if c == '/' && prev {
            continue;
        }
        prev = c == '/';
        out.push(c);
    }
    std::borrow::Cow::Owned(out)
}

/// A key with runs of `/` inside it collapsed (`t//data/x` → `t/data/x`).
/// Writers that build paths by string concatenation record such keys in
/// table metadata while Hadoop-style file systems store the collapsed
/// form: compare keys in this form. A leading `//` (UNC) is kept.
pub fn normalize_key(key: &str) -> std::borrow::Cow<'_, str> {
    collapse_slashes(key, if key.starts_with("//") { 2 } else { 0 })
}

/// A URI in the form paths found in table metadata are compared in:
/// `s3a://` and `s3n://` read as `s3://`, and runs of `/` in the path
/// collapsed ([`normalize_key`]). Only for comparisons: objects are read by
/// the key the metadata names.
pub fn normalize_uri(uri: &str) -> std::borrow::Cow<'_, str> {
    let Some(pos) = uri.find("://") else {
        return normalize_key(uri);
    };
    let scheme = &uri[..pos];
    // The same Azure object under its four schemes and two hosts.
    if ["abfss", "abfs", "wasbs", "wasb"]
        .iter()
        .any(|s| scheme.eq_ignore_ascii_case(s))
    {
        let rest = &uri[pos + 3..];
        let (host, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let host = host.replacen(".blob.", ".dfs.", 1);
        let at = format!("abfss://{host}");
        return std::borrow::Cow::Owned(
            collapse_slashes(&format!("{at}{path}"), at.len()).into_owned(),
        );
    }
    let s3_alias = scheme.eq_ignore_ascii_case("s3a") || scheme.eq_ignore_ascii_case("s3n");
    // The path starts after the authority (`file:///x` has an empty one).
    let after = pos + 3;
    let path_at = uri[after..].find('/').map_or(uri.len(), |i| after + i);
    match (s3_alias, collapse_slashes(uri, path_at)) {
        (false, c) => c,
        (true, c) => std::borrow::Cow::Owned(format!("s3{}", &c[pos..])),
    }
}

/// Join a key prefix and a relative path with exactly one `/`.
pub fn join_key(prefix: &str, rel: &str) -> String {
    let rel = rel.trim_start_matches('/');
    if prefix.is_empty() {
        rel.to_string()
    } else if prefix.ends_with('/') {
        format!("{prefix}{rel}")
    } else {
        format!("{prefix}/{rel}")
    }
}

/// The part of `key` below `prefix`, if it is below it.
pub fn strip_key_prefix<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    if prefix.is_empty() {
        return Some(key);
    }
    let p = prefix.trim_end_matches('/');
    key.strip_prefix(p).and_then(|r| {
        if r.is_empty() {
            Some(r)
        } else {
            r.strip_prefix('/')
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_drive_paths_are_local() {
        for s in [r"C:\data\t", "C:/data/t", "d:", r"Z:\"] {
            assert!(
                matches!(Location::parse(s).unwrap(), Location::Local(_)),
                "{s}"
            );
        }
    }

    #[test]
    fn unc_and_verbatim_paths_are_local() {
        for s in [r"\\server\share\t", r"\\?\C:\data", "//server/share/t"] {
            assert!(
                matches!(Location::parse(s).unwrap(), Location::Local(_)),
                "{s}"
            );
        }
    }

    #[test]
    fn s3_uris() {
        assert_eq!(
            Location::parse("s3://bkt/a/b/").unwrap(),
            Location::S3 {
                bucket: "bkt".into(),
                key: "a/b/".into()
            }
        );
        assert_eq!(
            Location::parse("S3A://bkt").unwrap(),
            Location::S3 {
                bucket: "bkt".into(),
                key: "".into()
            }
        );
        assert!(Location::parse("s3:///x").is_err());
        assert_eq!(
            Location::parse("s3n://bkt/a").unwrap(),
            Location::S3 {
                bucket: "bkt".into(),
                key: "a".into()
            }
        );
    }

    #[test]
    fn uris_and_keys_compare_normalized() {
        assert_eq!(
            normalize_uri("s3a://b/t//data///x.parquet"),
            "s3://b/t/data/x.parquet"
        );
        assert_eq!(normalize_uri("S3N://b/t/x"), "s3://b/t/x");
        assert_eq!(normalize_uri("s3://b/t/x"), "s3://b/t/x");
        assert!(matches!(
            normalize_uri("s3://b/t/x"),
            std::borrow::Cow::Borrowed(_)
        ));
        assert_eq!(normalize_uri("file:///w//t/x"), "file:///w/t/x");
        assert_eq!(normalize_uri("/w//t"), "/w/t");
        assert_eq!(normalize_key("t//data/x"), "t/data/x");
        assert_eq!(normalize_key("//srv/share//x"), "//srv/share/x");
        let s3 = Location::parse("s3://b/t").unwrap();
        assert_eq!(s3.resolve_uri("s3n://b/t/x").as_deref(), Some("t/x"));
    }

    #[test]
    fn unknown_schemes_are_rejected() {
        assert!(matches!(
            Location::parse("ftp://b/k"),
            Err(CoreError::Unsupported(_))
        ));
    }

    #[test]
    fn google_and_azure_uris() {
        let g = Location::parse("gs://bkt/a/b").unwrap();
        assert_eq!(g.display_safe(), "gs://bkt/a/b");
        assert_eq!(g.resolve_uri("gs://bkt/a/b/x").as_deref(), Some("a/b/x"));
        assert_eq!(g.resolve_uri("s3://bkt/a/b/x"), None);
        assert!(Location::parse("gs://b%2Eevil.com/x").is_err());
        let a = Location::parse("abfss://c-1@acct.dfs.core.windows.net/t/x").unwrap();
        assert_eq!(
            a.display_safe(),
            "abfss://c-1@acct.dfs.core.windows.net/t/x"
        );
        assert_eq!(a.root_key(), "t/x");
        for same in [
            "wasbs://c-1@acct.blob.core.windows.net/t/x/f",
            "abfs://c-1@acct.dfs.core.windows.net/t/x/f",
        ] {
            assert_eq!(a.resolve_uri(same).as_deref(), Some("t/x/f"), "{same}");
            assert_eq!(
                normalize_uri(same),
                "abfss://c-1@acct.dfs.core.windows.net/t/x/f"
            );
        }
        assert_eq!(
            a.resolve_uri("abfss://c-1@other.dfs.core.windows.net/t/x/f"),
            None
        );
        for bad in [
            "abfss://c@acct.dfs.evil.com/t",
            "abfss://c@acct.core.windows.net/t",
            "abfss://acct.dfs.core.windows.net/t",
            "abfss://c@a.b.dfs.core.windows.net/t",
            "abfss://C%2F@acct.dfs.core.windows.net/t",
        ] {
            assert!(Location::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn file_uris() {
        assert_eq!(
            file_uri_to_path("file:///tmp/a%20b").unwrap(),
            PathBuf::from("/tmp/a b")
        );
        assert_eq!(
            file_uri_to_path("file:/tmp/x").unwrap(),
            PathBuf::from("/tmp/x")
        );
        assert_eq!(
            file_uri_to_path("file:///C:/x/y").unwrap(),
            PathBuf::from("C:/x/y")
        );
        assert_eq!(
            file_uri_to_path("file://srv/share/x").unwrap(),
            PathBuf::from(r"\\srv\share\x")
        );
    }

    #[test]
    fn https_location_is_scrubbed_in_display() {
        let l =
            Location::parse("https://h/x.parquet?X-Amz-Signature=abc&X-Amz-Credential=k").unwrap();
        let shown = l.display_safe();
        assert!(!shown.contains("abc"), "{shown}");
    }

    #[test]
    fn resolve_uri_maps_into_key_space() {
        let s3 = Location::parse("s3://b/t").unwrap();
        assert_eq!(
            s3.resolve_uri("s3://b/t/data/x.parquet").as_deref(),
            Some("t/data/x.parquet")
        );
        assert_eq!(s3.resolve_uri("s3a://b/t/x").as_deref(), Some("t/x"));
        assert_eq!(s3.resolve_uri("s3://other/t/x"), None);
        let local = Location::Local(PathBuf::from("/w"));
        assert_eq!(local.resolve_uri("file:/w/t/x").as_deref(), Some("/w/t/x"));
        assert_eq!(local.resolve_uri("/w/t/x").as_deref(), Some("/w/t/x"));
        assert_eq!(local.resolve_uri("s3://b/x"), None);
        // Metadata paths are literal, not URI-encoded.
        assert_eq!(
            local.resolve_uri("file:///w/k=a%20b?c#d/x").as_deref(),
            Some("/w/k=a%20b?c#d/x")
        );
    }

    #[test]
    fn key_helpers() {
        assert_eq!(join_key("a/b", "c"), "a/b/c");
        assert_eq!(join_key("a/b/", "/c"), "a/b/c");
        assert_eq!(join_key("", "c"), "c");
        assert_eq!(strip_key_prefix("a/b/c", "a/b"), Some("c"));
        assert_eq!(strip_key_prefix("a/bc", "a/b"), None);
    }
}

/// Whether `ip` is this machine, a private, shared or link-local network
/// (where cloud metadata services live), or not routable at all.
pub fn is_internal_ip(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V4(ip) => {
            let o = ip.octets();
            ip.is_loopback()
                || ip.is_private()
                || ip.is_link_local()
                || ip.is_unspecified()
                || o[0] == 0
                || (o[0] == 100 && (64..128).contains(&o[1]))
                // Protocol assignments, documentation, benchmarking.
                || (o[0] == 192 && o[1] == 0 && matches!(o[2], 0 | 2))
                || (o[0] == 198 && (o[1] & 0xfe) == 18)
                || (o[0] == 198 && o[1] == 51 && o[2] == 100)
                || (o[0] == 203 && o[1] == 0 && o[2] == 113)
                // Multicast, reserved, broadcast.
                || o[0] >= 224
        }
        std::net::IpAddr::V6(ip) => {
            let s = ip.segments();
            // Forms that carry an IPv4 address a gateway or the kernel may
            // deliver to: judged by that address.
            let v4 = |hi: u16, lo: u16| {
                let ([a, b], [c, d]) = (hi.to_be_bytes(), lo.to_be_bytes());
                is_internal_ip(std::net::Ipv4Addr::new(a, b, c, d).into())
            };
            ip.is_loopback()
                || ip.is_unspecified()
                || (s[0] & 0xfe00) == 0xfc00
                || (s[0] & 0xffc0) == 0xfe80
                || (s[0] & 0xffc0) == 0xfec0
                || (s[0] & 0xff00) == 0xff00
                || (s[0] == 0x2001 && s[1] == 0x0db8)
                || match s {
                    // IPv4-mapped, IPv4-translated, IPv4-compatible.
                    [0, 0, 0, 0, 0, 0xffff, a, b]
                    | [0, 0, 0, 0, 0xffff, 0, a, b]
                    | [0, 0, 0, 0, 0, 0, a, b] => v4(a, b),
                    // NAT64: the well-known prefix, and the local-use one,
                    // whose layout only its operator knows.
                    [0x64, 0xff9b, 0, 0, 0, 0, a, b] => v4(a, b),
                    [0x64, 0xff9b, 1, ..] => true,
                    // 6to4; Teredo carries the client's address inverted.
                    [0x2002, a, b, ..] => v4(a, b),
                    [0x2001, 0, .., a, b] => v4(!a, !b),
                    _ => false,
                }
        }
    }
}

/// Whether `uri` is an http(s) URL of this machine, a private or link-local
/// network, or a cloud metadata service: what an untrusted caller (an
/// agent over MCP) must not make Corecut read. Names are judged as
/// written; [`public_only`] also refuses names that resolve inside.
///
/// For a location already parsed: a string that does not parse is not
/// "public", so there is no form of this that takes one.
pub fn is_internal_http(u: &Url) -> bool {
    match u.host() {
        Some(url::Host::Domain(d)) => {
            let d = d.trim_end_matches('.').to_ascii_lowercase();
            d.is_empty()
                || d == "localhost"
                || d.ends_with(".localhost")
                || d.ends_with(".internal")
                || d.parse::<std::net::IpAddr>().is_ok_and(is_internal_ip)
        }
        Some(url::Host::Ipv4(ip)) => is_internal_ip(ip.into()),
        Some(url::Host::Ipv6(ip)) => is_internal_ip(ip.into()),
        None => true,
    }
}

static PUBLIC_ONLY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// From now on, every connection this process makes resolves names itself
/// and refuses addresses inside ([`is_internal_ip`]): set by the MCP server,
/// whose caller is not trusted. A name that only resolves inside fails.
pub fn set_public_only() {
    PUBLIC_ONLY.store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Whether [`set_public_only`] was called.
pub fn public_only() -> bool {
    PUBLIC_ONLY.load(std::sync::atomic::Ordering::SeqCst)
}

/// A resolver that drops addresses inside ([`is_internal_ip`]).
#[derive(Debug, Default)]
pub struct PublicResolver;

impl reqwest::dns::Resolve for PublicResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|a| !is_internal_ip(a.ip()))
                .collect();
            if addrs.is_empty() {
                return Err(format!("{host} resolves only to internal addresses").into());
            }
            Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// `b` with [`PublicResolver`] (and no proxy, which would resolve for us)
/// when the process is [`public_only`].
pub fn guard_client(b: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    if public_only() {
        b.no_proxy().dns_resolver(PublicResolver)
    } else {
        b
    }
}

#[cfg(test)]
mod internal_hosts {
    fn is_internal_http(u: &str) -> bool {
        super::is_internal_http(&u.parse().unwrap())
    }

    #[test]
    fn metadata_services_and_private_networks_are_internal() {
        for u in [
            "http://169.254.169.254/latest/meta-data/",
            "http://127.0.0.1:9000/b/t",
            "http://localhost/t",
            "https://10.1.2.3/t",
            "http://[::1]/t",
            "http://metadata.google.internal/",
            "http://100.100.100.200/",
            "http://localhost./t",
            "http://metadata.google.internal./",
            "http://[::ffff:169.254.169.254]/",
            "http://0.0.0.0/",
            "http://198.18.0.1/",
            "http://198.19.255.1/",
            "http://240.0.0.1/",
            "http://255.255.255.255/",
            "http://224.0.0.1/",
            "http://192.0.0.192/",
            // NAT64, 6to4, IPv4-compatible and -translated, Teredo.
            "http://[64:ff9b::7f00:1]/",
            "http://[64:ff9b:1::a00:1]/",
            "http://[2002:7f00:1::]/",
            "http://[2002:a9fe:a9fe::1]/",
            "http://[::127.0.0.1]/",
            "http://[::ffff:0:127.0.0.1]/",
            "http://[2001:0:1:2:3:4:80ff:fffe]/",
            "http://[ff02::1]/",
            "http://[fec0::1]/",
        ] {
            assert!(is_internal_http(u), "{u}");
        }
        for u in [
            "https://data.example.com/t",
            "https://data.example.com./t",
            "http://[::ffff:8.8.8.8]/",
            "http://[64:ff9b::808:808]/",
            "http://[2002:808:808::1]/",
            "http://[2606:4700::1111]/",
            "http://198.20.0.1/",
            "http://192.1.0.1/",
        ] {
            assert!(!is_internal_http(u), "{u}");
        }
    }

    #[tokio::test]
    async fn the_public_resolver_refuses_names_that_resolve_inside() {
        use reqwest::dns::Resolve;
        let r = super::PublicResolver;
        let e = r.resolve("localhost".parse().unwrap()).await;
        assert!(e.is_err());
    }
}
