//! AWS credential chain: environment → profile (static keys from the
//! credentials or config file; SSO, assumed-role and `credential_process`
//! profiles through `aws configure export-credentials`) → ECS container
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
    /// Keys a catalog vended for one table: used first.
    vended: Option<Credentials>,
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
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap_or_default();
        Self {
            env,
            profile: None,
            cache: Mutex::new(None),
            client,
            vended: None,
        }
    }

    /// Uses `profile` (when given) instead of the environment's keys and `AWS_PROFILE`.
    pub fn with_profile(mut self, profile: Option<String>) -> Self {
        self.profile = profile.filter(|p| !p.trim().is_empty());
        self
    }

    /// Signs with `vended` (a catalog's keys for the table) before any
    /// other source.
    pub fn with_vended(mut self, vended: Option<Credentials>) -> Self {
        self.vended = vended;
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
        if let Some(v) = &self.vended {
            return Ok(Some(v.clone()));
        }
        let env = self.env;
        if let Some(name) = &self.profile {
            return match self.load_profile().await? {
                Some(c) => Ok(Some(c)),
                None => Err(CoreError::InvalidArgument(format!(
                    "AWS profile `{name}` has no access keys and no SSO, role or credential_process login in the AWS credentials or config file"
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
        if let Some(c) = self.load_profile().await? {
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

    fn credentials_file(&self) -> Option<PathBuf> {
        (self.env)("AWS_SHARED_CREDENTIALS_FILE")
            .map(PathBuf::from)
            .or_else(|| self.home().map(|h| h.join(".aws").join("credentials")))
    }

    fn config_file(&self) -> Option<PathBuf> {
        (self.env)("AWS_CONFIG_FILE")
            .map(PathBuf::from)
            .or_else(|| self.home().map(|h| h.join(".aws").join("config")))
    }

    /// The profile's section in the config file (`[default]` / `[profile name]`).
    fn config_section(&self, name: &str) -> Option<HashMap<String, String>> {
        let mut ini = parse_ini(&std::fs::read_to_string(self.config_file()?).ok()?);
        if name == "default" {
            ini.remove("default")
        } else {
            ini.remove(&format!("profile {name}"))
        }
    }

    /// Static keys from the credentials file, then the config file; for a
    /// profile that only names a login (SSO, assumed role, credential
    /// process), the AWS CLI's `configure export-credentials`.
    async fn load_profile(&self) -> Result<Option<Credentials>> {
        let name = self.profile_name();
        let creds = self
            .credentials_file()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|t| parse_ini(&t).remove(&name));
        if let Some(c) = creds.as_ref().and_then(static_keys) {
            return Ok(Some(c));
        }
        let config = self.config_section(&name);
        if let Some(c) = config.as_ref().and_then(static_keys) {
            return Ok(Some(c));
        }
        let delegated = [creds.as_ref(), config.as_ref()]
            .into_iter()
            .flatten()
            .any(|sec| {
                [
                    "sso_session",
                    "sso_start_url",
                    "role_arn",
                    "credential_process",
                ]
                .iter()
                .any(|k| sec.contains_key(*k))
            });
        if !delegated {
            return Ok(None);
        }
        let program = (self.env)("CORECUT_AWS_CLI").unwrap_or_else(|| "aws".into());
        export_credentials(program, name).await.map(Some)
    }

    /// Region: an explicitly chosen profile's own region first, then
    /// `AWS_REGION` / `AWS_DEFAULT_REGION`, then the active profile's region.
    pub fn region(&self) -> Option<String> {
        let from_profile = || {
            self.config_section(&self.profile_name())
                .and_then(|mut s| s.remove("region"))
        };
        let from_env = || (self.env)("AWS_REGION").or_else(|| (self.env)("AWS_DEFAULT_REGION"));
        if self.profile.is_some() {
            from_profile().or_else(from_env)
        } else {
            from_env().or_else(from_profile)
        }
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
        let resp = req.send().await.map_err(|e| {
            CoreError::Credentials(crate::redact::scrub(&format!("container endpoint: {e}")))
        })?;
        if !resp.status().is_success() {
            return Err(CoreError::Credentials(format!(
                "container endpoint returned HTTP {}",
                resp.status().as_u16()
            )));
        }
        let body = resp.text().await.map_err(|e| {
            CoreError::Credentials(crate::redact::scrub(&format!("container endpoint: {e}")))
        })?;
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
        let enc_role = crate::probe::sigv4::encode_query(role);
        let resp = get(format!(
            "/latest/meta-data/iam/security-credentials/{enc_role}"
        ))
        .await
        .map_err(|e| {
            CoreError::Credentials(crate::redact::scrub(&format!("instance metadata: {e}")))
        })?;
        if !resp.status().is_success() {
            return Err(CoreError::Credentials(format!(
                "instance metadata returned HTTP {}",
                resp.status().as_u16()
            )));
        }
        let body = resp.text().await.map_err(|e| {
            CoreError::Credentials(crate::redact::scrub(&format!("instance metadata: {e}")))
        })?;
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

fn static_keys(sec: &HashMap<String, String>) -> Option<Credentials> {
    Some(Credentials {
        access_key: sec.get("aws_access_key_id")?.clone(),
        secret_key: sec.get("aws_secret_access_key")?.clone(),
        session_token: sec.get("aws_session_token").cloned(),
        expires_at_ms: None,
    })
}

/// How long `aws configure export-credentials` may take (an SSO token refresh
/// is a network round trip; an expired login fails fast).
const EXPORT_TIMEOUT: Duration = Duration::from_secs(30);

/// Credentials of a login-based profile (SSO, assumed role, credential
/// process) from the AWS CLI, which resolves and refreshes them:
/// `aws configure export-credentials --profile NAME --format process`.
async fn export_credentials(program: String, profile: String) -> Result<Credentials> {
    let shown = profile.clone();
    let out = tokio::task::spawn_blocking(move || run_with_timeout(&program, &profile))
        .await
        .map_err(|e| CoreError::Credentials(format!("AWS CLI: {e}")))?;
    let fail = |why: String| {
        CoreError::Credentials(crate::redact::scrub(&format!(
            "AWS profile `{shown}` needs a login: {why}. Run `aws sso login --profile {shown}` (or fix the profile) and try again"
        )))
    };
    let out = match out {
        Ok(o) => o,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(CoreError::Credentials(format!(
                "AWS profile `{shown}` uses SSO, a role or credential_process, which needs the AWS CLI v2 (`aws`) on PATH; install it or use a profile with access keys"
            )));
        }
        Err(e) => return Err(fail(e.to_string())),
    };
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let line = err
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .unwrap_or("the AWS CLI failed");
        return Err(fail(line.to_string()));
    }
    parse_process_creds(&String::from_utf8_lossy(&out.stdout))
        .map_err(|_| fail("the AWS CLI returned no credentials".into()))
}

fn run_with_timeout(program: &str, profile: &str) -> std::io::Result<std::process::Output> {
    use std::io::Read;
    use std::process::{Command, Stdio};
    let mut child = Command::new(program)
        .args([
            "configure",
            "export-credentials",
            "--profile",
            profile,
            "--format",
            "process",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    // Drain stdout and stderr concurrently on helper threads so large output
    // cannot fill the OS pipe buffer and deadlock try_wait().
    let stdout_handle = child.stdout.take().map(|mut r| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = r.by_ref().take(1 << 20).read_to_end(&mut buf);
            buf
        })
    });
    let stderr_handle = child.stderr.take().map(|mut r| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = r.by_ref().take(1 << 20).read_to_end(&mut buf);
            buf
        })
    });
    let deadline = std::time::Instant::now() + EXPORT_TIMEOUT;
    let status = loop {
        if let Some(st) = child.try_wait()? {
            break st;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the AWS CLI did not answer within 30 s",
            ));
        }
        std::thread::sleep(Duration::from_millis(25));
    };
    let stdout = stdout_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();
    Ok(std::process::Output {
        status,
        stdout,
        stderr,
    })
}

/// `credential_process` JSON (`Version`, `AccessKeyId`, `SecretAccessKey`,
/// `SessionToken`, `Expiration`).
fn parse_process_creds(body: &str) -> Result<Credentials> {
    let mut c = parse_json_creds(body)?;
    if c.session_token.is_none() {
        let v: serde_json::Value = serde_json::from_str(body)
            .map_err(|_| CoreError::Credentials("malformed credential response".into()))?;
        c.session_token = v
            .get("SessionToken")
            .and_then(|x| x.as_str())
            .map(str::to_string);
    }
    Ok(c)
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
                     [work]\naws_access_key_id = WORK\naws_secret_access_key = w\n\
                     [role-creds]\ncredential_process = /opt/bin/get-creds\n",
                )
                .unwrap();
                std::fs::write(
                    d.path().join("config"),
                    "[default]\nregion = us-west-2\n[profile work]\nregion = eu-central-1\n\
                     [profile sso-only]\nsso_start_url = https://example.invalid\nregion = ap-east-1\n\
                     [profile in-config]\naws_access_key_id = CFG\naws_secret_access_key = c\n\
                     [profile region-less]\nsso_session = corp\n",
                )
                .unwrap();
                // A stand-in for `aws configure export-credentials`.
                let cli = d.path().join("fake-aws");
                std::fs::write(
                    &cli,
                    "#!/bin/sh\n[ \"$4\" = sso-only ] || [ \"$4\" = role-creds ] || { echo 'Error: SSO session expired' >&2; exit 255; }\n\
                     echo '{\"Version\": 1, \"AccessKeyId\": \"SSO\", \"SecretAccessKey\": \"s\", \"SessionToken\": \"t\", \"Expiration\": \"2099-01-01T00:00:00+00:00\"}'\n",
                )
                .unwrap();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o755)).unwrap();
                }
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
            "CORECUT_AWS_CLI" => Some(aws_dir().join("fake-aws").display().to_string()),
            other => env_keys(other),
        }
    }

    fn env_with_region(k: &str) -> Option<String> {
        match k {
            "AWS_REGION" => Some("sa-east-1".into()),
            other => env_files_and_keys(other),
        }
    }

    fn env_without_cli(k: &str) -> Option<String> {
        match k {
            "CORECUT_AWS_CLI" => Some(aws_dir().join("no-such-aws").display().to_string()),
            other => env_files_and_keys(other),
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
    async fn a_missing_profile_is_an_error_not_a_fallback() {
        let chain = CredentialChain::with_env(env_files_and_keys).with_profile(Some("nope".into()));
        let e = chain.get().await.unwrap_err();
        assert_eq!(e.code(), "E_INVALID_ARGUMENT", "{e}");
    }

    #[tokio::test]
    async fn keys_in_the_config_file_count() {
        let chain =
            CredentialChain::with_env(env_files_and_keys).with_profile(Some("in-config".into()));
        assert_eq!(chain.get().await.unwrap().unwrap().access_key, "CFG");
    }

    #[test]
    fn an_explicit_profile_region_wins_over_the_environment() {
        let p = CredentialChain::with_env(env_with_region).with_profile(Some("work".into()));
        assert_eq!(p.region().as_deref(), Some("eu-central-1"));
        // A profile without a region falls back to the environment.
        let p = CredentialChain::with_env(env_with_region).with_profile(Some("region-less".into()));
        assert_eq!(p.region().as_deref(), Some("sa-east-1"));
        // No explicit profile: the environment comes first.
        assert_eq!(
            CredentialChain::with_env(env_with_region)
                .region()
                .as_deref(),
            Some("sa-east-1")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn login_profiles_are_exported_by_the_aws_cli() {
        let chain =
            CredentialChain::with_env(env_files_and_keys).with_profile(Some("sso-only".into()));
        let c = chain.get().await.unwrap().unwrap();
        assert_eq!(c.access_key, "SSO");
        assert_eq!(c.session_token.as_deref(), Some("t"));
        assert!(c.expires_at_ms.is_some());
        assert_eq!(chain.region().as_deref(), Some("ap-east-1"));
        // An expired login says how to fix it.
        let e = CredentialChain::with_env(env_files_and_keys)
            .with_profile(Some("region-less".into()))
            .get()
            .await
            .unwrap_err();
        assert!(
            e.to_string()
                .contains("aws sso login --profile region-less"),
            "{e}"
        );
        assert!(e.to_string().contains("SSO session expired"), "{e}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_login_in_the_credentials_file_is_exported_too() {
        let chain =
            CredentialChain::with_env(env_files_and_keys).with_profile(Some("role-creds".into()));
        assert_eq!(chain.get().await.unwrap().unwrap().access_key, "SSO");
    }

    #[tokio::test]
    async fn login_profiles_without_the_aws_cli_say_so() {
        let e = CredentialChain::with_env(env_without_cli)
            .with_profile(Some("sso-only".into()))
            .get()
            .await
            .unwrap_err();
        assert!(e.to_string().contains("AWS CLI v2"), "{e}");
    }

    #[test]
    fn profiles_are_listed_from_both_files() {
        let names = CredentialChain::with_env(env_files_and_keys).profiles();
        assert_eq!(
            names,
            [
                "default",
                "in-config",
                "region-less",
                "role-creds",
                "sso-only",
                "work"
            ]
        );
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
