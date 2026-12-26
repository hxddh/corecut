//! Scrubbing of secrets from any text that leaves the process (logs, errors,
//! archives, exported scripts).

use std::sync::OnceLock;

use regex::Regex;

/// Replacement marker.
pub const REDACTED: &str = "«redacted»";

/// Query parameters that carry signatures or tokens (compared
/// case-insensitively, percent-decoded); see also [`is_secret_param`].
const SECRET_PARAMS: &[&str] = &[
    "x-amz-signature",
    "x-amz-credential",
    "x-amz-security-token",
    "x-amz-algorithm",
    "x-amz-date",
    "x-amz-expires",
    "x-amz-signedheaders",
    "signature",
    "sig",
    "se",
    "sp",
    "sv",
    "token",
    "access_token",
    "awsaccesskeyid",
    "expires",
    "key",
    "x-goog-signature",
    "x-goog-credential",
    "auth",
    "authorization",
    "sas",
    "policy",
    "jwt",
    "bearer",
    "session",
    "assertion",
    "password",
    "passwd",
    "pwd",
    "pass",
    "ossaccesskeyid",
    "googleaccessid",
    "key-pair-id",
    "hmac",
    "q-ak",
    // The rest of an Azure SAS.
    "st",
    "sr",
    "ss",
    "srt",
    "spr",
    "sip",
    "si",
    "skoid",
    "sktid",
    "skt",
    "ske",
    "sks",
    "skv",
];

/// Whether a query parameter may carry a secret: a listed name, or one that
/// says so by its last word (`security-token`, `idToken`, `api_key`).
fn is_secret_param(name: &str) -> bool {
    let name = percent_encoding::percent_decode_str(name)
        .decode_utf8_lossy()
        .trim()
        .to_ascii_lowercase();
    let bare: String = name.chars().filter(char::is_ascii_alphanumeric).collect();
    SECRET_PARAMS.contains(&name.as_str())
        || [
            "token",
            "signature",
            "secret",
            "credential",
            "credentials",
            "password",
            "apikey",
            "accesskey",
            "secretkey",
            "accesskeyid",
        ]
        .iter()
        .any(|w| bare.ends_with(w))
}

struct Patterns {
    url_query: Regex,
    userinfo: Regex,
    header: Regex,
    access_key: Regex,
    jwt: Regex,
    secret_kv: Regex,
}

fn patterns() -> &'static Patterns {
    static P: OnceLock<Patterns> = OnceLock::new();
    P.get_or_init(|| Patterns {
        url_query: Regex::new(r#"(?i)\b([a-z][a-z0-9+.\-]*://[^\s?#"'<>]*)\?([^\s#"'<>]*)"#)
            .expect("static regex"),
        userinfo: Regex::new(r#"(?i)\b([a-z][a-z0-9+.\-]*://)[^/\s@"'<>]+@"#).expect("static regex"),
        header: Regex::new(
            r#"(?i)\b(authorization|x-amz-security-token|cookie|set-cookie|proxy-authorization)\s*[:=]\s*[^\r\n]+"#,
        )
        .expect("static regex"),
        access_key: Regex::new(r"\b(AKIA|ASIA|AROA|AIDA|ABIA|ACCA|AGPA|ANPA|ANVA|APKA|AIPA|ASCA)[A-Z0-9]{16}\b").expect("static regex"),
        jwt: Regex::new(r"\beyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}")
            .expect("static regex"),
        secret_kv: Regex::new(
            r#"(?i)\b(aws_secret_access_key|aws_session_token|secret_access_key|secret[_-]?key|api[_-]?key|access[_-]?token|session[_-]?token|client[_-]?secret|password|passwd)\s*[:=]\s*["']?[^\s"',;]+"#,
        )
        .expect("static regex"),
    })
}

/// Remove credentials, signatures and tokens from `text`.
pub fn scrub(text: &str) -> String {
    let p = patterns();
    let s = p.userinfo.replace_all(text, |c: &regex::Captures<'_>| {
        // An Azure address names its container where others put a user.
        let azure = ["abfs", "wasb"]
            .iter()
            .any(|a| c[1].get(..4).is_some_and(|s| s.eq_ignore_ascii_case(a)));
        if azure && !c[0][c[1].len()..].contains(':') {
            c[0].to_string()
        } else {
            format!("{}{REDACTED}@", &c[1])
        }
    });
    let s = p.url_query.replace_all(&s, |c: &regex::Captures<'_>| {
        let kept: Vec<String> = c[2]
            .split('&')
            .filter(|kv| !kv.is_empty())
            .map(|kv| {
                let name = kv.split('=').next().unwrap_or("");
                if is_secret_param(name) {
                    format!("{name}={REDACTED}")
                } else {
                    kv.to_string()
                }
            })
            .collect();
        if kept.is_empty() {
            c[1].to_string()
        } else {
            format!("{}?{}", &c[1], kept.join("&"))
        }
    });
    let s = p.header.replace_all(&s, |c: &regex::Captures<'_>| {
        format!("{}: {REDACTED}", &c[1])
    });
    let s = p.secret_kv.replace_all(&s, |c: &regex::Captures<'_>| {
        format!("{}={REDACTED}", &c[1])
    });
    let s = p.access_key.replace_all(&s, REDACTED);
    let s = p.jwt.replace_all(&s, REDACTED);
    s.into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presigned_url_parameters_are_removed() {
        let u = "https://b.s3.amazonaws.com/k.parquet?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F2013&X-Amz-Signature=deadbeef&partNumber=1";
        let s = scrub(u);
        assert!(!s.contains("deadbeef"), "{s}");
        assert!(!s.contains("AKIAIOSFODNN7EXAMPLE"), "{s}");
        assert!(s.contains("partNumber=1"), "{s}");
        assert!(s.starts_with("https://b.s3.amazonaws.com/k.parquet?"));
    }

    #[test]
    fn userinfo_headers_and_keys_are_removed() {
        let t = "GET https://user:pa55@h/x Authorization: AWS4-HMAC-SHA256 Credential=X, sig\nx-amz-security-token: FQoGZXIvYXdzE aws_secret_access_key=wJalrXUtnFEMI/K7MDENG ASIAABCDEFGHIJKLMNOP";
        let s = scrub(t);
        for leaked in [
            "pa55",
            "AWS4-HMAC-SHA256 Credential",
            "FQoGZXIvYXdzE",
            "wJalrXUtnFEMI",
            "ASIAABCDEFGHIJKLMNOP",
        ] {
            assert!(!s.contains(leaked), "leaked {leaked} in {s}");
        }
    }

    #[test]
    fn jwt_is_removed() {
        let s = scrub(
            "token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36",
        );
        assert!(!s.contains("eyJ"), "{s}");
    }

    #[test]
    fn plain_text_is_untouched() {
        let t = "s3://bucket/table/data/part-0001.parquet";
        assert_eq!(scrub(t), t);
    }
}

// ---------------------------------------------------------------------------
// Full anonymisation (`--redact`)
// ---------------------------------------------------------------------------

/// Directory names kept verbatim when redacting paths: they describe table
/// layout, not data.
const STRUCTURAL: &[&str] = &[
    "data",
    "metadata",
    "_versions",
    "_deletions",
    "_indices",
    "_transactions",
    "_delta_log",
    "_sidecars",
    "_change_data",
    ".hoodie",
];

/// File extensions that say what a file is; any other (`x.acme`) may be a
/// name.
const EXTENSIONS: &[&str] = &[
    "parquet", "parq", "orc", "avro", "lance", "arrow", "feather", "json", "crc", "puffin", "bin",
    "txn", "manifest", "idx", "gz", "zst", "snappy", "lz4", "csv",
];

/// Commit operations the table formats define. A writer may put any text
/// there.
const OPERATIONS: &[&str] = &[
    "append",
    "replace",
    "overwrite",
    "delete",
    "unknown",
    "detached",
    "write",
    "update",
    "merge",
    "truncate",
    "optimize",
    "restore",
    "clone",
    "convert",
    "reorg",
    "fsck",
    "copy into",
    "streaming update",
    "vacuum start",
    "vacuum end",
    "compute stats",
    "cluster by",
    "create table",
    "create table as select",
    "create or replace table",
    "create or replace table as select",
    "replace table",
    "replace table as select",
    "set tblproperties",
    "unset tblproperties",
    "add columns",
    "change column",
    "drop columns",
    "rename column",
    "replace columns",
    "add constraint",
    "drop constraint",
    "add feature",
    "drop feature",
    "upgrade protocol",
];

/// Salted BLAKE3 anonymiser.
#[derive(Clone)]
pub struct Redactor {
    key: [u8; 32],
}

impl std::fmt::Debug for Redactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Redactor(«salt»)")
    }
}

impl Redactor {
    pub fn new(salt: &[u8]) -> Self {
        Self {
            key: *blake3::hash(salt).as_bytes(),
        }
    }

    /// A random 32-byte salt from the OS.
    pub fn random_salt() -> crate::Result<Vec<u8>> {
        let mut s = vec![0u8; 32];
        getrandom::fill(&mut s).map_err(|e| crate::CoreError::Io(e.to_string()))?;
        Ok(s)
    }

    /// Public fingerprint of the salt: equal fingerprints mean comparable
    /// identifiers across archives.
    pub fn fingerprint(&self) -> String {
        blake3::hash(&self.key).to_hex()[..16].to_string()
    }

    /// 16 hex characters of the keyed hash.
    pub fn h(&self, s: &str) -> String {
        blake3::keyed_hash(&self.key, s.as_bytes()).to_hex()[..16].to_string()
    }

    /// Hash every path segment except structural directory names; keep a
    /// known file extension.
    pub fn path(&self, p: &str) -> String {
        let segs: Vec<&str> = p.split('/').collect();
        let n = segs.len();
        segs.iter()
            .enumerate()
            .map(|(i, seg)| {
                if seg.is_empty() || STRUCTURAL.contains(seg) {
                    (*seg).to_string()
                } else if i + 1 == n {
                    match seg.rsplit_once('.') {
                        Some((stem, ext))
                            if !stem.is_empty()
                                && EXTENSIONS.contains(&ext.to_ascii_lowercase().as_str()) =>
                        {
                            format!("{}.{ext}", self.h(stem))
                        }
                        _ => self.h(seg),
                    }
                } else {
                    self.h(seg)
                }
            })
            .collect::<Vec<_>>()
            .join("/")
    }

    /// Hash each dotted component of a column path.
    pub fn column_path(&self, p: &str) -> String {
        p.split('.')
            .map(|s| self.h(s))
            .collect::<Vec<_>>()
            .join(".")
    }

    /// Redact a dataset in place and the column paths of its assessment.
    ///
    /// Sort keys become order-preserving dense ranks (so overlap analysis
    /// still works); display values, names, paths, writers and partition
    /// values are replaced or removed.
    pub fn dataset(
        &self,
        ds: &mut crate::model::Dataset,
        assessment: &mut crate::rules::Assessment,
    ) {
        use crate::keycodec::uint_key;
        let ranks = crate::rules::chunk_ranks(ds);
        for (c, (lo, hi)) in ds.chunks.iter_mut().zip(ranks) {
            c.min_sort_key = lo.map(|v| uint_key(v).into());
            c.max_sort_key = hi.map(|v| uint_key(v).into());
            c.min_rank = lo.into();
            c.max_rank = hi.into();
            c.min_display = None;
            c.max_display = None;
        }
        let m = &mut ds.meta;
        m.dataset_id = self.h(&format!("{}{}", m.dataset_id, m.location));
        m.location = format!("redacted://{}", self.h(&m.location));
        for w in &mut m.warnings {
            w.message = "(redacted)".into();
        }
        if let crate::model::OrphanAnalysis::Disabled(r) = &mut m.orphan_analysis {
            *r = "(redacted)".into();
        }
        m.redaction = "redacted".into();
        for s in &mut ds.snapshots {
            s.refs = s.refs.iter().map(|r| self.h(r)).collect();
            if let Some(op) = &mut s.operation
                && !OPERATIONS.contains(&op.trim().to_ascii_lowercase().as_str())
            {
                *op = "other".into();
            }
        }
        let mut names = std::collections::BTreeMap::new();
        // Declared keys are matched as resolution matched them (case aside)
        // and take the redacted name of the column they matched.
        let declared: std::collections::BTreeMap<String, i32> = assessment
            .config
            .keys
            .iter()
            .filter_map(|k| {
                let f = ds
                    .fields
                    .iter()
                    .find(|f| f.path == *k)
                    .or_else(|| ds.fields.iter().find(|f| f.path.eq_ignore_ascii_case(k)))?;
                Some((k.clone(), f.field_id))
            })
            .collect();
        for f in &mut ds.fields {
            f.name = self.h(&f.name);
            f.path = self.column_path(&f.path);
            names.insert(f.field_id, f.path.clone());
        }
        for fr in &mut ds.fragments {
            if let Some(p) = &fr.partition {
                let v: serde_json::Value =
                    serde_json::from_str(p).unwrap_or(serde_json::Value::Null);
                let red: serde_json::Map<String, serde_json::Value> = v
                    .as_object()
                    .map(|o| {
                        o.iter()
                            .map(|(k, v)| {
                                (self.h(k), serde_json::Value::String(self.h(&v.to_string())))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                fr.partition = Some(serde_json::Value::Object(red).to_string());
            }
        }
        for f in &mut ds.files {
            f.path = self.path(&f.path);
            f.writer = f.writer.as_ref().map(|w| self.h(w));
            if let crate::model::ProbeStatus::Skipped(r) = &mut f.probe {
                use crate::formats::iceberg::{DANGLING, SPREAD};
                use crate::formats::manifest_stats::MANIFEST;
                // How a file was modelled carries no name: kept.
                if r != DANGLING && r != SPREAD && r != MANIFEST && r != "pinned by ref" {
                    *r = "(redacted)".into();
                }
            }
        }
        // Named after columns; scripts of a redacted archive go without.
        ds.meta.maintenance.partition_fields.clear();
        for i in &mut ds.indices {
            i.index_id = self.h(&i.index_id);
            i.name = self.h(&i.name);
        }
        for c in &mut assessment.columns {
            c.path = names
                .get(&c.field_id)
                .cloned()
                .unwrap_or_else(|| self.column_path(&c.path));
        }
        for f in &mut assessment.findings {
            for col in &mut f.columns {
                *col = self.column_path(col);
            }
        }
        assessment.partitions = None;
        let keys = &mut assessment.keys;
        for k in &mut keys.keys {
            k.path = names
                .get(&k.field_id)
                .cloned()
                .unwrap_or_else(|| self.column_path(&k.path));
        }
        for p in keys
            .candidates
            .iter_mut()
            .chain(keys.unknown.iter_mut())
            .chain(keys.unjudged.iter_mut())
        {
            *p = self.column_path(p);
        }
        for p in &mut assessment.config.keys {
            *p = match declared.get(p.as_str()).and_then(|id| names.get(id)) {
                Some(n) => n.clone(),
                None => self.column_path(p),
            };
        }
    }
}

#[cfg(test)]
mod redactor_tests {
    use super::*;

    #[test]
    fn paths_keep_structure_and_extension() {
        let r = Redactor::new(b"salt");
        let p = r.path("data/customer_id=42/part-0001.parquet");
        assert!(p.starts_with("data/"), "{p}");
        assert!(p.ends_with(".parquet"));
        assert!(!p.contains("customer") && !p.contains("42/") && !p.contains("part-0001"));
        assert_eq!(r.path("x/y"), r.path("x/y"));
        assert_ne!(Redactor::new(b"a").h("x"), Redactor::new(b"b").h("x"));
        assert_eq!(
            Redactor::new(b"a").fingerprint(),
            Redactor::new(b"a").fingerprint()
        );
    }
}
