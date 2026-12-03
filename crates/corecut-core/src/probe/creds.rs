//! AWS credential chain: environment → shared credentials file → ECS container
//! endpoint → EC2 IMDSv2. Secrets never appear in `Debug` output.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use tokio::sync::Mutex;

use crate::error::{CoreError, Result};

/// A set of AWS credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
    pub expires_at_ms: Option<i64>,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("access_key", &"«redacted»")
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

/// Environment lookup, injectable for tests.
pub type EnvFn = fn(&str) -> Option<String>;

fn real_env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}

/// Caching credential provider.
pub struct CredentialChain {
    env: EnvFn,
    /// A profile chosen explicitly (GUI, `--profile`): it wins over the
    /// environment's keys and `AWS_PROFILE`, and must exist.
    profile: Option<String>,
    cache: Mutex<Option<Credentials>>,
    client: reqwest::Client,
}

impl fmt::Debug for CredentialChain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CredentialChain")
    }
}

impl Default for CredentialChain {
    fn default() -> Self {
        Self::with_env(real_env)
    }
}

impl CredentialChain {
    pub fn with_env(env: EnvFn) -> Self {
        let client = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap_or_default();
        Self {
            env,
            profile: None,
            cache: Mutex::new(None),
            client,
        }
    }

    /// Uses `profile` (when given) instead of the environment's keys and `AWS_PROFILE`.
    pub fn with_profile(mut self, profile: Option<String>) -> Self {
        self.profile = profile.filter(|p| !p.trim().is_empty());
        self
    }

    /// Current credentials, or `None` when no source provides any.
    pub async fn get(&self) -> Result<Option<Credentials>> {
        let mut guard = self.cache.lock().await;
        let now = chrono::Utc::now().timestamp_millis();
        if let Some(c) = guard.as_ref()
            && c.expires_at_ms.is_none_or(|e| e - now > 5 * 60 * 1000)
        {
            return Ok(Some(c.clone()));
        }
        let fresh = self.resolve().await?;
        guard.clone_from(&fresh);
        Ok(fresh)
    }

    async fn resolve(&self) -> Result<Option<Credentials>> {
        let env = self.env;
        if let Some(name) = &self.profile {
            return match self.load_profile()? {
                Some(c) => Ok(Some(c)),
                None => Err(CoreError::InvalidArgument(format!(
                    "AWS profile `{name}` has no access keys in the shared credentials file"
                ))),
            };
        }
        if let (Some(a), Some(s)) = (env("AWS_ACCESS_KEY_ID"), env("AWS_SECRET_ACCESS_KEY")) {
            return Ok(Some(Credentials {
                access_key: a,
                secret_key: s,
                session_token: env("AWS_SESSION_TOKEN"),
                expires_at_ms: None,
            }));
        }
        if let Some(c) = self.load_profile()? {
            return Ok(Some(c));
        }
        if let Some(c) = self.load_ecs().await? {
            return Ok(Some(c));
        }
        if env("AWS_EC2_METADATA_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
            return Ok(None);
        }
        self.load_imds().await
    }

    fn profile_name(&self) -> String {
        self.profile
            .clone()
            .or_else(|| (self.env)("AWS_PROFILE"))
            .unwrap_or_else(|| "default".into())
    }

    /// Profile names found in the shared credentials and config files, sorted.
    pub fn profiles(&self) -> Vec<String> {
        let mut out = std::collections::BTreeSet::new();
        let creds = (self.env)("AWS_SHARED_CREDENTIALS_FILE")
            .map(PathBuf::from)
            .or_else(|| self.home().map(|h| h.join(".aws").join("credentials")));
        if let Some(text) = creds.and_then(|p| std::fs::read_to_string(p).ok()) {
            out.extend(parse_ini(&text).into_keys());
        }
        let config = (self.env)("AWS_CONFIG_FILE")
            .map(PathBuf::from)
            .or_else(|| self.home().map(|h| h.join(".aws").join("config")));
        if let Some(text) = config.and_then(|p| std::fs::read_to_string(p).ok()) {
            out.extend(parse_ini(&text).into_keys().filter_map(|k| {
                if k == "default" {
                    Some(k)
                } else {
                    k.strip_prefix("profile ").map(|n| n.trim().to_string())
                }
            }));
        }
        out.into_iter().collect()
    }

    fn home(&self) -> Option<PathBuf> {
        (self.env)("HOME")
            .or_else(|| (self.env)("USERPROFILE"))
            .map(PathBuf::from)
    }

    fn load_profile(&self) -> Result<Option<Credentials>> {
        let path = (self.env)("AWS_SHARED_CREDENTIALS_FILE")
            .map(PathBuf::from)
            .or_else(|| self.home().map(|h| h.join(".aws").join("credentials")));
        let Some(path) = path else { return Ok(None) };
        let Ok(text) = std::fs::read_to_string(&path) else {
            return Ok(None);
        };
        let ini = parse_ini(&text);
        let Some(sec) = ini.get(&self.profile_name()) else {
            return Ok(None);
        };
        match (
            sec.get("aws_access_key_id"),
            sec.get("aws_secret_access_key"),
        ) {
            (Some(a), Some(s)) => Ok(Some(Credentials {
                access_key: a.clone(),
                secret_key: s.clone(),
                session_token: sec.get("aws_session_token").cloned(),
                expires_at_ms: None,
            })),
            _ => Ok(None),
        }
    }

    /// Region from env or the shared config file.
    pub fn region(&self) -> Option<String> {
        if let Some(r) = (self.env)("AWS_REGION").or_else(|| (self.env)("AWS_DEFAULT_REGION")) {
            return Some(r);
        }
        let path = (self.env)("AWS_CONFIG_FILE")
            .map(PathBuf::from)
            .or_else(|| self.home().map(|h| h.join(".aws").join("config")))?;
        let ini = parse_ini(&std::fs::read_to_string(path).ok()?);
        let name = self.profile_name();
        let sec = if name == "default" {
            ini.get("default")
        } else {
            ini.get(&format!("profile {name}"))
        }?;
        sec.get("region").cloned()
    }

    async fn load_ecs(&self) -> Result<Option<Credentials>> {
        let url = if let Some(rel) = (self.env)("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") {
            format!("http://169.254.170.2{rel}")
        } else if let Some(full) = (self.env)("AWS_CONTAINER_CREDENTIALS_FULL_URI") {
            full
        } else {
            return Ok(None);
        };
        let mut req = self.client.get(&url);
        if let Some(tok) = (self.env)("AWS_CONTAINER_AUTHORIZATION_TOKEN") {
            req = req.header("Authorization", tok);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| CoreError::Credentials(format!("container endpoint: {e}")))?;
        let body = resp
            .text()
            .await
            .map_err(|e| CoreError::Credentials(format!("container endpoint: {e}")))?;
        parse_json_creds(&body).map(Some)
    }

    async fn load_imds(&self) -> Result<Option<Credentials>> {
        const BASE: &str = "http://169.254.169.254";
        // The IMDSv2 session token is the only non-GET request Corecut makes; it
        // goes to the instance metadata service, never to storage.
        #[allow(clippy::disallowed_methods)]
        let token = self
            .client
            .put(format!("{BASE}/latest/api/token"))
            .header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
            .send()
            .await;
        let Ok(token) = token else { return Ok(None) };
        if !token.status().is_success() {
            return Ok(None);
        }
        let Ok(token) = token.text().await else {
            return Ok(None);
        };
        let get = |path: String| {
            self.client
                .get(format!("{BASE}{path}"))
                .header("X-aws-ec2-metadata-token", token.clone())
                .send()
        };
        let Ok(role) = get("/latest/meta-data/iam/security-credentials/".into()).await else {
            return Ok(None);
        };
        if !role.status().is_success() {
            return Ok(None);
        }
        let role = role.text().await.unwrap_or_default();
        let Some(role) = role.lines().next().filter(|r| !r.is_empty()) else {
            return Ok(None);
        };
        let resp = get(format!("/latest/meta-data/iam/security-credentials/{role}"))
            .await
            .map_err(|e| CoreError::Credentials(format!("instance metadata: {e}")))?;
        let body = resp
            .text()
            .await
            .map_err(|e| CoreError::Credentials(format!("instance metadata: {e}")))?;
        parse_json_creds(&body).map(Some)
    }
}

fn parse_json_creds(body: &str) -> Result<Credentials> {
    let v: serde_json::Value = serde_json::from_str(body)
        .map_err(|_| CoreError::Credentials("malformed credential response".into()))?;
    let s = |k: &str| v.get(k).and_then(|x| x.as_str()).map(str::to_string);
    let (Some(a), Some(sk)) = (s("AccessKeyId"), s("SecretAccessKey")) else {
        return Err(CoreError::Credentials(
            "credential response lacks keys".into(),
        ));
    };
    let expires_at_ms = s("Expiration")
        .and_then(|e| chrono::DateTime::parse_from_rfc3339(&e).ok())
        .map(|d| d.timestamp_millis());
    Ok(Credentials {
        access_key: a,
        secret_key: sk,
        session_token: s("Token"),
        expires_at_ms,
    })
}

/// Minimal INI parser for AWS config files.
pub fn parse_ini(text: &str) -> HashMap<String, HashMap<String, String>> {
    let mut out: HashMap<String, HashMap<String, String>> = HashMap::new();
    let mut cur: Option<String> = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(name) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            cur = Some(name.trim().to_string());
            continue;
        }
        if let (Some(sec), Some((k, v))) = (&cur, line.split_once('=')) {
            out.entry(sec.clone())
                .or_default()
                .insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_keys(k: &str) -> Option<String> {
        match k {
            "AWS_ACCESS_KEY_ID" => Some("AKIDEXAMPLE".into()),
            "AWS_SECRET_ACCESS_KEY" => Some("secret".into()),
            "AWS_SESSION_TOKEN" => Some("tok".into()),
            _ => None,
        }
    }

    #[tokio::test]
    async fn env_credentials_take_precedence() {
        let c = CredentialChain::with_env(env_keys)
            .get()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c.access_key, "AKIDEXAMPLE");
        assert_eq!(c.session_token.as_deref(), Some("tok"));
        assert!(!format!("{c:?}").contains("secret"));
    }

    static AWS_DIR: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();

    fn aws_dir() -> &'static std::path::Path {
        AWS_DIR
            .get_or_init(|| {
                let d = tempfile::tempdir().unwrap();
                std::fs::write(
                    d.path().join("credentials"),
                    "[default]\naws_access_key_id = DEF\naws_secret_access_key = d\n\
                     [work]\naws_access_key_id = WORK\naws_secret_access_key = w\n",
                )
                .unwrap();
                std::fs::write(
                    d.path().join("config"),
                    "[default]\nregion = us-west-2\n[profile work]\nregion = eu-central-1\n\
                     [profile sso-only]\nsso_start_url = https://example.invalid\n",
                )
                .unwrap();
                d
            })
            .path()
    }

    fn env_files_and_keys(k: &str) -> Option<String> {
        match k {
            "AWS_SHARED_CREDENTIALS_FILE" => {
                Some(aws_dir().join("credentials").display().to_string())
            }
            "AWS_CONFIG_FILE" => Some(aws_dir().join("config").display().to_string()),
            "AWS_EC2_METADATA_DISABLED" => Some("true".into()),
            other => env_keys(other),
        }
    }

    #[tokio::test]
    async fn an_explicit_profile_wins_over_environment_keys() {
        let chain = CredentialChain::with_env(env_files_and_keys).with_profile(Some("work".into()));
        assert_eq!(chain.get().await.unwrap().unwrap().access_key, "WORK");
        assert_eq!(chain.region().as_deref(), Some("eu-central-1"));
        // Without one, the environment's keys still come first.
        let env = CredentialChain::with_env(env_files_and_keys);
        assert_eq!(env.get().await.unwrap().unwrap().access_key, "AKIDEXAMPLE");
        assert_eq!(env.region().as_deref(), Some("us-west-2"));
        // A blank profile is no profile.
        let blank = CredentialChain::with_env(env_files_and_keys).with_profile(Some(" ".into()));
        assert_eq!(
            blank.get().await.unwrap().unwrap().access_key,
            "AKIDEXAMPLE"
        );
    }

    #[tokio::test]
    async fn a_missing_or_keyless_profile_is_an_error_not_a_fallback() {
        for name in ["nope", "sso-only"] {
            let chain =
                CredentialChain::with_env(env_files_and_keys).with_profile(Some(name.into()));
            let e = chain.get().await.unwrap_err();
            assert_eq!(e.code(), "E_INVALID_ARGUMENT", "{name}: {e}");
        }
    }

    #[test]
    fn profiles_are_listed_from_both_files() {
        let names = CredentialChain::with_env(env_files_and_keys).profiles();
        assert_eq!(names, ["default", "sso-only", "work"]);
    }

    #[test]
    fn ini_and_json() {
        let ini = parse_ini(
            "[default]\naws_access_key_id = A\naws_secret_access_key=B\n[profile x]\nregion = eu-west-1\n",
        );
        assert_eq!(ini["default"]["aws_access_key_id"], "A");
        assert_eq!(ini["profile x"]["region"], "eu-west-1");
        let c = parse_json_creds(r#"{"AccessKeyId":"A","SecretAccessKey":"B","Token":"T","Expiration":"2030-01-01T00:00:00Z"}"#).unwrap();
        assert_eq!(c.session_token.as_deref(), Some("T"));
        assert!(c.expires_at_ms.is_some());
    }
}
