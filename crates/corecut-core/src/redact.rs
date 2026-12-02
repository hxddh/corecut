//! Scrubbing of secrets from any text that leaves the process (logs, errors,
//! archives, exported scripts).

use std::sync::OnceLock;

use regex::Regex;

/// Replacement marker.
pub const REDACTED: &str = "«redacted»";

/// Query parameters that carry signatures or tokens (compared case-insensitively).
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
];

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
            r#"(?i)\b(authorization|x-amz-security-token|cookie|set-cookie|proxy-authorization)\s*[:=]\s*[^\r\n,;]+"#,
        )
        .expect("static regex"),
        access_key: Regex::new(r"\b(AKIA|ASIA|AROA|AIDA)[A-Z0-9]{16}\b").expect("static regex"),
        jwt: Regex::new(r"\beyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}")
            .expect("static regex"),
        secret_kv: Regex::new(
            r#"(?i)\b(aws_secret_access_key|aws_session_token|secret_access_key|secret[_-]?key|password|passwd)\s*[:=]\s*["']?[^\s"',;]+"#,
        )
        .expect("static regex"),
    })
}

/// Remove credentials, signatures and tokens from `text`.
pub fn scrub(text: &str) -> String {
    let p = patterns();
    let s = p.userinfo.replace_all(text, |c: &regex::Captures<'_>| {
        format!("{}{REDACTED}@", &c[1])
    });
    let s = p.url_query.replace_all(&s, |c: &regex::Captures<'_>| {
        let kept: Vec<String> = c[2]
            .split('&')
            .filter(|kv| !kv.is_empty())
            .map(|kv| {
                let name = kv.split('=').next().unwrap_or("");
                if SECRET_PARAMS.contains(&name.to_ascii_lowercase().as_str()) {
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
