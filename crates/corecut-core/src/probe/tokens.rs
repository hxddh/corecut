//! Sign-in for Google Cloud Storage and Azure Blob Storage.
//!
//! Google: `GOOGLE_OAUTH_ACCESS_TOKEN` → the application default credentials
//! (`GOOGLE_APPLICATION_CREDENTIALS` or gcloud's file: a user's login or a
//! service account's key) → `gcloud auth print-access-token` → the metadata
//! server. Azure: a SAS (`AZURE_STORAGE_SAS_TOKEN`) or an account key
//! (`AZURE_STORAGE_KEY`), then a token: `AZURE_ACCESS_TOKEN` → a client
//! secret → a federated token (workload identity) → `az account
//! get-access-token` → the managed identity. With none of them requests go
//! out unsigned, as for a public bucket.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value as Json, json};
use tokio::sync::Mutex;

use super::creds::{EnvFn, command_output};
use super::sigv4::encode_query;
use crate::error::{CoreError, Result};
use crate::redact::scrub;

/// A token closer to expiry than this is fetched again.
const MARGIN_MS: i64 = 5 * 60 * 1000;

fn fail(what: &str, why: impl fmt::Display) -> CoreError {
    CoreError::Credentials(scrub(&format!("{what}: {why}")))
}

/// Whose tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cloud {
    Google,
    Azure {
        /// Host suffix of the account's cloud.
        suffix: String,
    },
}

/// A bearer token, fetched when needed and kept until it runs out.
pub struct Tokens {
    cloud: Cloud,
    env: EnvFn,
    cache: Mutex<Option<(Option<String>, i64)>>,
}

impl fmt::Debug for Tokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tokens")
            .field("cloud", &self.cloud)
            .finish_non_exhaustive()
    }
}

struct Token {
    value: String,
    expires_ms: i64,
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// `{"access_token": …, "expires_in": …}`, whose number Azure's metadata
/// service writes as text.
fn parse_token(what: &str, body: &str) -> Result<Token> {
    let v: Json = serde_json::from_str(body).map_err(|_| fail(what, "a malformed answer"))?;
    let value = v
        .get("access_token")
        .and_then(Json::as_str)
        .ok_or_else(|| fail(what, "an answer without a token"))?
        .to_string();
    let secs = match v.get("expires_in") {
        Some(Json::String(s)) => s.parse().ok(),
        Some(n) => n.as_i64(),
        None => None,
    };
    Ok(Token {
        value,
        expires_ms: now_ms() + secs.unwrap_or(600) * 1000,
    })
}

fn client(internal: bool) -> Result<reqwest::Client> {
    let b = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(concat!("corecut/", env!("CARGO_PKG_VERSION")));
    // The metadata service is on this machine's own link.
    let b = if internal {
        b.no_proxy()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(3))
    } else {
        crate::location::guard_client(
            b.connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(30)),
        )
    };
    b.build().map_err(CoreError::network)
}

/// A form sent to an identity service, never to storage.
async fn exchange(what: &str, url: &str, form: &[(&str, &str)]) -> Result<Token> {
    let u = crate::location::parse_endpoint(url)?;
    if u.scheme() != "https" && !crate::location::is_internal_http(&u) {
        return Err(fail(what, "its address is not https"));
    }
    let body = form
        .iter()
        .map(|(k, v)| format!("{k}={}", encode_query(v)))
        .collect::<Vec<_>>()
        .join("&");
    #[allow(clippy::disallowed_methods)]
    let resp = client(false)?
        .post(u)
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await
        .map_err(|e| fail(what, e))?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| fail(what, e))?;
    if !status.is_success() {
        let v: Json = serde_json::from_str(&text).unwrap_or_default();
        let why = v
            .get("error_description")
            .or_else(|| v.get("error"))
            .and_then(Json::as_str)
            .and_then(|s| s.lines().next())
            .unwrap_or("refused");
        return Err(fail(what, format!("HTTP {}: {why}", status.as_u16())));
    }
    parse_token(what, &text)
}

/// A token from a metadata service on this machine; `None` when there is none.
async fn from_metadata(url: &str, header: (&str, &str)) -> Option<Token> {
    let resp = client(true)
        .ok()?
        .get(url)
        .header(header.0, header.1)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    parse_token("metadata service", &resp.text().await.ok()?).ok()
}

/// What a cloud's own command line tool prints; `None` when it is not
/// installed or nobody is signed in.
async fn from_cli(program: &'static str, args: &'static [&'static str]) -> Option<String> {
    let program = if cfg!(windows) {
        format!("{program}.cmd")
    } else {
        program.to_string()
    };
    let args = args.iter().map(|a| (*a).to_string()).collect::<Vec<_>>();
    let out = tokio::task::spawn_blocking(move || command_output(&program, &args))
        .await
        .ok()?
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
}

/// A service account's signed request for a token.
fn assertion(email: &str, pem: &str, key_id: Option<&str>, aud: &str, now: i64) -> Result<String> {
    let bad = |why: &str| fail("the service account's key", why);
    let der: String = pem
        .lines()
        .filter(|l| !l.starts_with("-----"))
        .map(str::trim)
        .collect();
    let der = STANDARD.decode(der).map_err(|_| bad("not a PEM key"))?;
    let key = ring::rsa::KeyPair::from_pkcs8(&der).map_err(|e| bad(&e.to_string()))?;
    let part = |v: &Json| URL_SAFE_NO_PAD.encode(v.to_string());
    let mut head = json!({"alg": "RS256", "typ": "JWT"});
    if let Some(k) = key_id {
        head["kid"] = json!(k);
    }
    let claims = json!({
        "iss": email,
        "scope": "https://www.googleapis.com/auth/devstorage.read_only",
        "aud": aud,
        "iat": now,
        "exp": now + 3600,
    });
    let text = format!("{}.{}", part(&head), part(&claims));
    let mut sig = vec![0; key.public().modulus_len()];
    key.sign(
        &ring::signature::RSA_PKCS1_SHA256,
        &ring::rand::SystemRandom::new(),
        text.as_bytes(),
        &mut sig,
    )
    .map_err(|_| bad("signing failed"))?;
    Ok(format!("{text}.{}", URL_SAFE_NO_PAD.encode(sig)))
}

impl Tokens {
    pub fn new(cloud: Cloud, env: EnvFn) -> Self {
        Self {
            cloud,
            env,
            cache: Mutex::new(None),
        }
    }

    /// The token to send now; `None` when nobody is signed in.
    pub async fn get(&self) -> Result<Option<String>> {
        let mut c = self.cache.lock().await;
        if let Some((t, until)) = c.as_ref()
            && *until - now_ms() > MARGIN_MS
        {
            return Ok(t.clone());
        }
        let t = match &self.cloud {
            Cloud::Google => self.google().await?,
            Cloud::Azure { suffix } => self.azure(suffix).await?,
        };
        let (value, until) = match t {
            Some(t) => (Some(t.value), t.expires_ms),
            None => (None, i64::MAX),
        };
        *c = Some((value.clone(), until));
        Ok(value)
    }

    fn fixed(value: String) -> Token {
        Token {
            value,
            expires_ms: i64::MAX,
        }
    }

    async fn google(&self) -> Result<Option<Token>> {
        let env = self.env;
        if let Some(t) = env("GOOGLE_OAUTH_ACCESS_TOKEN") {
            return Ok(Some(Self::fixed(t)));
        }
        let named = env("GOOGLE_APPLICATION_CREDENTIALS").map(PathBuf::from);
        let file = named.clone().or_else(|| {
            let dir = env("CLOUDSDK_CONFIG").map(PathBuf::from).or_else(|| {
                if cfg!(windows) {
                    Some(PathBuf::from(env("APPDATA")?).join("gcloud"))
                } else {
                    Some(PathBuf::from(env("HOME")?).join(".config/gcloud"))
                }
            })?;
            Some(dir.join("application_default_credentials.json"))
        });
        let mut other = None;
        if let Some(f) = file {
            match std::fs::read_to_string(&f) {
                Ok(text) => match self.google_file(&text).await? {
                    Ok(t) => return Ok(Some(t)),
                    Err(kind) => other = Some(kind),
                },
                Err(e) if named.is_some() => {
                    return Err(fail("GOOGLE_APPLICATION_CREDENTIALS", e));
                }
                Err(_) => {}
            }
        }
        if let Some(t) = from_cli("gcloud", &["auth", "print-access-token"]).await {
            return Ok(Some(Token {
                value: t,
                // How long it lives is not printed: ask again soon.
                expires_ms: now_ms() + MARGIN_MS + 5 * 60 * 1000,
            }));
        }
        if let Some(kind) = other {
            return Err(fail(
                "Google credentials",
                format!(
                    "a file of type `{kind}` is not supported; sign in with gcloud, or set GOOGLE_OAUTH_ACCESS_TOKEN"
                ),
            ));
        }
        Ok(from_metadata(
            "http://169.254.169.254/computeMetadata/v1/instance/service-accounts/default/token",
            ("Metadata-Flavor", "Google"),
        )
        .await)
    }

    /// A token for a credentials file; the inner `Err` is a type not
    /// supported.
    async fn google_file(&self, text: &str) -> Result<std::result::Result<Token, String>> {
        const WHAT: &str = "Google credentials";
        const TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
        let v: Json = serde_json::from_str(text).map_err(|_| fail(WHAT, "not a JSON file"))?;
        let s = |k: &str| v.get(k).and_then(Json::as_str);
        let need = |k: &str| s(k).ok_or_else(|| fail(WHAT, format!("`{k}` is missing")));
        match s("type").unwrap_or_default() {
            "authorized_user" => exchange(
                WHAT,
                TOKEN_URI,
                &[
                    ("grant_type", "refresh_token"),
                    ("client_id", need("client_id")?),
                    ("client_secret", need("client_secret")?),
                    ("refresh_token", need("refresh_token")?),
                ],
            )
            .await
            .map(Ok),
            "service_account" => {
                let uri = s("token_uri").unwrap_or(TOKEN_URI);
                let jwt = assertion(
                    need("client_email")?,
                    need("private_key")?,
                    s("private_key_id"),
                    uri,
                    now_ms() / 1000,
                )?;
                exchange(
                    WHAT,
                    uri,
                    &[
                        ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                        ("assertion", &jwt),
                    ],
                )
                .await
                .map(Ok)
            }
            kind => Ok(Err(kind.chars().take(40).collect())),
        }
    }

    async fn azure(&self, suffix: &str) -> Result<Option<Token>> {
        const WHAT: &str = "Microsoft Entra ID";
        const SCOPE: &str = "https://storage.azure.com/.default";
        let env = self.env;
        if let Some(t) = env("AZURE_ACCESS_TOKEN") {
            return Ok(Some(Self::fixed(t)));
        }
        if let (Some(tenant), Some(id)) = (env("AZURE_TENANT_ID"), env("AZURE_CLIENT_ID")) {
            let host = env("AZURE_AUTHORITY_HOST").unwrap_or_else(|| {
                match suffix {
                    "core.chinacloudapi.cn" => "https://login.partner.microsoftonline.cn",
                    "core.usgovcloudapi.net" => "https://login.microsoftonline.us",
                    _ => "https://login.microsoftonline.com",
                }
                .into()
            });
            let url = format!(
                "{}/{}/oauth2/v2.0/token",
                host.trim_end_matches('/'),
                encode_query(&tenant)
            );
            let common = [
                ("grant_type", "client_credentials"),
                ("client_id", id.as_str()),
                ("scope", SCOPE),
            ];
            if let Some(secret) = env("AZURE_CLIENT_SECRET") {
                let mut form = common.to_vec();
                form.push(("client_secret", &secret));
                return exchange(WHAT, &url, &form).await.map(Some);
            }
            if let Some(f) = env("AZURE_FEDERATED_TOKEN_FILE") {
                let jwt = std::fs::read_to_string(&f)
                    .map_err(|e| fail("AZURE_FEDERATED_TOKEN_FILE", e))?;
                let mut form = common.to_vec();
                form.push((
                    "client_assertion_type",
                    "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
                ));
                form.push(("client_assertion", jwt.trim()));
                return exchange(WHAT, &url, &form).await.map(Some);
            }
        }
        if let Some(t) = from_cli(
            "az",
            &[
                "account",
                "get-access-token",
                "--resource",
                "https://storage.azure.com/",
                "--output",
                "json",
            ],
        )
        .await
            && let Ok(v) = serde_json::from_str::<Json>(&t)
            && let Some(value) = v.get("accessToken").and_then(Json::as_str)
        {
            let until = v.get("expires_on").and_then(Json::as_i64);
            return Ok(Some(Token {
                value: value.into(),
                expires_ms: until.map_or(now_ms() + 2 * MARGIN_MS, |s| s * 1000),
            }));
        }
        let mut url = "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https%3A%2F%2Fstorage.azure.com%2F".to_string();
        if let Some(id) = env("AZURE_CLIENT_ID") {
            url.push_str(&format!("&client_id={}", encode_query(&id)));
        }
        Ok(from_metadata(&url, ("Metadata", "true")).await)
    }
}

/// How requests to an Azure account are authorized.
#[derive(Debug)]
pub enum AzureAuth {
    None,
    /// The parameters of a shared access signature.
    Sas(Secret<Vec<(String, String)>>),
    /// The account's key.
    Key(Secret<Vec<u8>>),
    Token(Tokens),
}

/// A value that never shows in `Debug` output.
pub struct Secret<T>(pub T);

impl<T> fmt::Debug for Secret<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("«redacted»")
    }
}

impl AzureAuth {
    /// The way in for `account`: a SAS or a key belongs to one account, and
    /// is not used for another.
    pub fn from_env(account: &str, suffix: &str, env: EnvFn) -> Result<Self> {
        let mine = env("AZURE_STORAGE_ACCOUNT")
            .or_else(|| env("AZURE_STORAGE_ACCOUNT_NAME"))
            .is_none_or(|a| a == account);
        if mine {
            if let Some(s) = env("AZURE_STORAGE_SAS_TOKEN") {
                let q = url::form_urlencoded::parse(s.trim().trim_start_matches('?').as_bytes())
                    .into_owned()
                    .collect();
                return Ok(Self::Sas(Secret(q)));
            }
            if let Some(k) = env("AZURE_STORAGE_KEY").or_else(|| env("AZURE_STORAGE_ACCOUNT_KEY")) {
                let k = STANDARD
                    .decode(k.trim())
                    .map_err(|_| fail("AZURE_STORAGE_KEY", "not an account key"))?;
                return Ok(Self::Key(Secret(k)));
            }
        }
        Ok(Self::Token(Tokens::new(
            Cloud::Azure {
                suffix: suffix.into(),
            },
            env,
        )))
    }
}

/// The `Authorization` of a `GET` signed with an account's key. `headers`
/// are the `x-ms-*` ones, `path` the encoded path of the request.
pub fn shared_key(
    account: &str,
    key: &[u8],
    path: &str,
    query: &[(String, String)],
    headers: &[(&str, String)],
    range: &str,
    if_match: &str,
) -> String {
    let mut ms: Vec<_> = headers.iter().collect();
    ms.sort();
    let mut q: Vec<_> = query
        .iter()
        .map(|(k, v)| (k.to_lowercase(), v.clone()))
        .collect();
    q.sort();
    // GET, then ten standard headers (If-Match is the eighth), then Range.
    let mut s = format!("GET\n\n\n\n\n\n\n\n{if_match}\n\n\n{range}\n");
    for (k, v) in ms {
        s.push_str(&format!("{k}:{v}\n"));
    }
    s.push_str(&format!("/{account}{path}"));
    for (k, v) in q {
        s.push_str(&format!("\n{k}:{v}"));
    }
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(key).expect("any key length");
    mac.update(s.as_bytes());
    format!(
        "SharedKey {account}:{}",
        STANDARD.encode(mac.finalize().into_bytes())
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn a_key_or_sas_of_another_account_is_not_used() {
        fn env(k: &str) -> Option<String> {
            match k {
                "AZURE_STORAGE_ACCOUNT" => Some("mine".into()),
                "AZURE_STORAGE_KEY" => Some("c2VjcmV0".into()),
                _ => None,
            }
        }
        let a = |n| AzureAuth::from_env(n, "core.windows.net", env).unwrap();
        assert!(matches!(a("mine"), AzureAuth::Key(_)));
        assert!(matches!(a("other"), AzureAuth::Token(_)));
        assert!(!format!("{:?}", a("mine")).contains("ecret"));
        assert!(matches!(
            AzureAuth::from_env("x", "core.windows.net", no_env).unwrap(),
            AzureAuth::Token(_)
        ));
    }

    /// Signed by Microsoft's azure-storage-blob for the same requests.
    #[test]
    fn shared_keys_match_the_azure_sdk() {
        let own = |v: &[(&str, &str)]| -> Vec<(String, String)> {
            v.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect()
        };
        let common = |id: &str| {
            vec![
                ("x-ms-version", "2026-10-06".to_string()),
                ("x-ms-date", "Sat, 26 Dec 2026 03:12:47 GMT".to_string()),
                ("x-ms-client-request-id", id.to_string()),
            ]
        };
        let mut h = common("399c1000-00da-11f2-8762-35b938e07b0d");
        h.push(("x-ms-range", "bytes=5-14".to_string()));
        let key = b"0123456789abcdef";
        let path = "/con/a%20b/%C3%BC.parquet";
        assert_eq!(
            shared_key("acct", key, path, &[], &h, "", "\"0x1\""),
            "SharedKey acct:QG+gl68ZroKlp01jkLEo+oAWq7QU4tyOKF7bhuT2C7M="
        );
        let q = own(&[
            ("restype", "container"),
            ("comp", "list"),
            ("prefix", "t/x"),
            ("include", "deleted,versions"),
        ]);
        let h = common("39c84ab2-00da-11f2-8e59-99caccc5a14d");
        assert_eq!(
            shared_key("acct", key, "/con", &q, &h, "", ""),
            "SharedKey acct:TgK083RZnvSrh41BzcAPrcN3azXFVO6EYJrr5qHxyDo="
        );
    }

    #[test]
    fn tokens_parse_with_numbers_as_text() {
        let t = parse_token("x", r#"{"access_token":"T","expires_in":"3599"}"#).unwrap();
        assert_eq!(t.value, "T");
        assert!(t.expires_ms > now_ms() + 3_000_000);
        assert!(parse_token("x", "{}").is_err());
    }

    #[tokio::test]
    async fn an_explicit_token_wins() {
        fn env(k: &str) -> Option<String> {
            matches!(k, "GOOGLE_OAUTH_ACCESS_TOKEN" | "AZURE_ACCESS_TOKEN").then(|| "T0".into())
        }
        for c in [
            Cloud::Google,
            Cloud::Azure {
                suffix: "core.windows.net".into(),
            },
        ] {
            assert_eq!(
                Tokens::new(c, env).get().await.unwrap().as_deref(),
                Some("T0")
            );
        }
    }
}
