//! AWS credential chain, in the AWS SDKs' order: environment keys → web
//! identity (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN`, through STS
//! `AssumeRoleWithWebIdentity`) → profile (static keys from the credentials
//! or config file; SSO, assumed-role and `credential_process` profiles
//! through `aws configure export-credentials`) → container endpoint (ECS,
//! EKS Pod Identity) → EC2 IMDSv2. Keys a catalog vended for a table come
//! before all of them and are fetched again before they expire. Secrets
//! never appear in `Debug` output.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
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

/// Credentials closer to expiry than this are fetched again.
const REFRESH_MARGIN_MS: i64 = 5 * 60 * 1000;
/// After a refresh attempt, how long to keep using what we have before
/// asking the source again.
const REFRESH_BACKOFF_MS: i64 = 30 * 1000;

fn near_expiry(c: &Credentials, now_ms: i64) -> bool {
    c.expires_at_ms
        .is_some_and(|e| e - now_ms <= REFRESH_MARGIN_MS)
}

/// Fetches a fresh set of vended credentials (a catalog's keys for one table).
#[async_trait]
pub trait CredentialSource: Send + Sync {
    async fn fetch(&self) -> Result<Credentials>;
}

/// Keys a catalog vended for one table, and how to get new ones: the chain
/// stores the way to fetch them, not only the copy it got first. Clones
/// share the refreshed keys.
#[derive(Clone)]
pub struct Vended {
    inner: Arc<VendedInner>,
}

struct VendedInner {
    state: Mutex<VendedState>,
    source: Option<Box<dyn CredentialSource>>,
}

struct VendedState {
    creds: Credentials,
    /// No refresh is attempted before this time (ms since the epoch)
    /// while the keys we have still work.
    next_attempt_ms: i64,
}

impl fmt::Debug for Vended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Vended")
            .field("refreshable", &self.inner.source.is_some())
            .finish_non_exhaustive()
    }
}

impl Vended {
    fn new(creds: Credentials, source: Option<Box<dyn CredentialSource>>) -> Self {
        Self {
            inner: Arc::new(VendedInner {
                state: Mutex::new(VendedState {
                    creds,
                    next_attempt_ms: i64::MIN,
                }),
                source,
            }),
        }
    }

    /// Keys that are used as they are until they expire.
    pub fn fixed(creds: Credentials) -> Self {
        Self::new(creds, None)
    }

    /// Keys that `source` replaces when they come within 5 minutes of expiry.
    pub fn refreshing(creds: Credentials, source: impl CredentialSource + 'static) -> Self {
        Self::new(creds, Some(Box::new(source)))
    }

    /// The keys to sign with now: fetched again near expiry. A failed
    /// refresh keeps the old keys until they really expire, then fails.
    pub async fn get(&self) -> Result<Credentials> {
        self.get_at(chrono::Utc::now().timestamp_millis()).await
    }

    async fn get_at(&self, now: i64) -> Result<Credentials> {
        let mut st = self.inner.state.lock().await;
        let Some(source) = &self.inner.source else {
            return Ok(st.creds.clone());
        };
        if !near_expiry(&st.creds, now) {
            return Ok(st.creds.clone());
        }
        let expired = st.creds.expires_at_ms.is_some_and(|e| e <= now);
        if !expired && now < st.next_attempt_ms {
            return Ok(st.creds.clone());
        }
        st.next_attempt_ms = now.saturating_add(REFRESH_BACKOFF_MS);
        match source.fetch().await {
            Ok(fresh) => {
                st.creds = fresh;
                Ok(st.creds.clone())
            }
            Err(_) if !expired => Ok(st.creds.clone()),
            Err(e) => Err(CoreError::Credentials(crate::redact::scrub(&format!(
                "the catalog's credentials for this table expired and could not be refreshed: {e}"
            )))),
        }
    }
}

/// Environment lookup, injectable for tests.
pub type EnvFn = fn(&str) -> Option<String>;

pub(super) fn real_env(k: &str) -> Option<String> {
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
    vended: Option<Vended>,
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
    pub fn with_vended(mut self, vended: Option<Vended>) -> Self {
        self.vended = vended;
        self
    }

    /// Current credentials, or `None` when no source provides any.
    pub async fn get(&self) -> Result<Option<Credentials>> {
        let mut guard = self.cache.lock().await;
        let now = chrono::Utc::now().timestamp_millis();
        if let Some(c) = guard.as_ref()
            && !near_expiry(c, now)
        {
            return Ok(Some(c.clone()));
        }
        let fresh = self.resolve().await?;
        guard.clone_from(&fresh);
        Ok(fresh)
    }

    async fn resolve(&self) -> Result<Option<Credentials>> {
        if let Some(v) = &self.vended {
            return v.get().await.map(Some);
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
        if let Some(c) = self.load_web_identity().await? {
            return Ok(Some(c));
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
        // EKS Pod Identity rotates its token in a file: read it every time.
        let token = if let Some(file) = (self.env)("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") {
            let t = std::fs::read_to_string(&file).map_err(|e| {
                CoreError::Credentials(crate::redact::scrub(&format!(
                    "cannot read AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE `{file}`: {e}"
                )))
            })?;
            Some(t.trim().to_string()).filter(|t| !t.is_empty())
        } else {
            (self.env)("AWS_CONTAINER_AUTHORIZATION_TOKEN")
        };
        if let Some(tok) = token {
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

    /// IRSA: `AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` (and optionally
    /// `AWS_ROLE_SESSION_NAME`) exchanged through STS
    /// `AssumeRoleWithWebIdentity`, an unsigned call. The token file is read
    /// on every exchange (it is rotated).
    async fn load_web_identity(&self) -> Result<Option<Credentials>> {
        let env = self.env;
        let (Some(file), Some(role)) = (env("AWS_WEB_IDENTITY_TOKEN_FILE"), env("AWS_ROLE_ARN"))
        else {
            return Ok(None);
        };
        let token = std::fs::read_to_string(&file).map_err(|e| {
            CoreError::Credentials(crate::redact::scrub(&format!(
                "cannot read AWS_WEB_IDENTITY_TOKEN_FILE `{file}`: {e}"
            )))
        })?;
        let token = token.trim();
        if token.is_empty() {
            return Err(CoreError::Credentials(format!(
                "AWS_WEB_IDENTITY_TOKEN_FILE `{}` is empty",
                crate::redact::scrub(&file)
            )));
        }
        let session = env("AWS_ROLE_SESSION_NAME")
            .unwrap_or_else(|| format!("corecut-{}", chrono::Utc::now().timestamp_millis()));
        let endpoint = match env("AWS_ENDPOINT_URL_STS") {
            Some(e) => e,
            None => match self.region() {
                Some(r) if is_region_name(&r) => format!("https://sts.{r}.amazonaws.com/"),
                Some(r) => {
                    return Err(CoreError::InvalidArgument(format!(
                        "`{}` is not an AWS region name",
                        crate::redact::scrub(&r)
                    )));
                }
                None => "https://sts.amazonaws.com/".to_string(),
            },
        };
        let client = crate::location::guard_client(
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(30))
                .user_agent(concat!("corecut/", env!("CARGO_PKG_VERSION"))),
        )
        .build()
        .map_err(CoreError::network)?;
        let enc = crate::probe::sigv4::encode_query;
        let form = format!(
            "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn={}&RoleSessionName={}&WebIdentityToken={}",
            enc(&role),
            enc(&session),
            enc(token)
        );
        let fail = |why: String| {
            CoreError::Credentials(crate::redact::scrub(&format!(
                "STS AssumeRoleWithWebIdentity for `{role}`: {why}"
            )))
        };
        // STS takes the web identity token in a form body, never in a URL;
        // this request goes to STS, never to storage.
        #[allow(clippy::disallowed_methods)]
        let resp = client
            .post(&endpoint)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .header("Accept", "application/xml")
            .body(form)
            .send()
            .await
            .map_err(|e| fail(e.to_string()))?;
        let status = resp.status();
        let body = resp.text().await.map_err(|e| fail(e.to_string()))?;
        if !status.is_success() {
            let code = crate::probe::http::xml_tag(&body, "Code").unwrap_or_default();
            let msg = crate::probe::http::xml_tag(&body, "Message")
                .map(crate::probe::http::xml_unescape)
                .unwrap_or_default();
            return Err(fail(format!("HTTP {} {code} {msg}", status.as_u16())));
        }
        parse_sts_creds(&body)
            .map(Some)
            .map_err(|_| fail("the response has no credentials".into()))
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

/// Whether `r` looks like an AWS region (it becomes part of a host name).
fn is_region_name(r: &str) -> bool {
    !r.is_empty()
        && r.len() <= 32
        && r.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// The `Credentials` of an STS `AssumeRole*` XML response.
fn parse_sts_creds(xml: &str) -> Result<Credentials> {
    use crate::probe::http::{xml_tag, xml_unescape};
    let block = xml_tag(xml, "Credentials")
        .ok_or_else(|| CoreError::Credentials("STS response lacks credentials".into()))?;
    let field = |k: &str| xml_tag(block, k).map(|v| xml_unescape(v.trim()));
    let (Some(access_key), Some(secret_key)) = (field("AccessKeyId"), field("SecretAccessKey"))
    else {
        return Err(CoreError::Credentials("STS response lacks keys".into()));
    };
    Ok(Credentials {
        access_key,
        secret_key,
        session_token: field("SessionToken"),
        expires_at_ms: field("Expiration")
            .and_then(|e| chrono::DateTime::parse_from_rfc3339(&e).ok())
            .map(|d| d.timestamp_millis()),
    })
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
    let out = tokio::task::spawn_blocking(move || {
        let args = ["configure", "export-credentials", "--profile"]
            .map(str::to_string)
            .into_iter()
            .chain([profile, "--format".into(), "process".into()])
            .collect::<Vec<_>>();
        command_output(&program, &args)
    })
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

/// Run a cloud's command line tool, for at most [`EXPORT_TIMEOUT`].
pub(super) fn command_output(
    program: &str,
    args: &[String],
) -> std::io::Result<std::process::Output> {
    use std::io::Read;
    use std::process::{Command, Stdio};
    let mut child = Command::new(program)
        .args(args)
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
                "the command did not answer within 30 s",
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

    /// A server that answers every request with `status` and `body`, and
    /// records each request's head and body.
    async fn serve(
        status: u16,
        body: &'static str,
    ) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let rec = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = l.accept().await {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let n = sock.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    let text = String::from_utf8_lossy(&buf).into_owned();
                    if let Some(h) = text.find("\r\n\r\n") {
                        let len = text[..h]
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse::<usize>().ok())?
                            })
                            .unwrap_or(0);
                        if buf.len() >= h + 4 + len {
                            break;
                        }
                    }
                }
                rec.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf).into_owned());
                let resp = format!(
                    "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        (format!("http://{addr}"), seen)
    }

    fn header<'a>(req: &'a str, name: &str) -> Option<&'a str> {
        req.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case(name).then_some(v.trim())
        })
    }

    static CONTAINER_URL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    static TOKEN_DIR: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();

    fn token_dir() -> &'static std::path::Path {
        TOKEN_DIR
            .get_or_init(|| tempfile::tempdir().unwrap())
            .path()
    }

    fn env_container_file(k: &str) -> Option<String> {
        match k {
            "AWS_CONTAINER_CREDENTIALS_FULL_URI" => CONTAINER_URL.get().cloned(),
            "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE" => {
                Some(token_dir().join("pod-identity").display().to_string())
            }
            "AWS_CONTAINER_AUTHORIZATION_TOKEN" => Some("inline-token".into()),
            "AWS_EC2_METADATA_DISABLED" => Some("true".into()),
            "HOME" => Some(token_dir().display().to_string()),
            _ => None,
        }
    }

    fn env_container_inline(k: &str) -> Option<String> {
        match k {
            "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE" => None,
            other => env_container_file(other),
        }
    }

    #[tokio::test]
    async fn pod_identity_reads_the_token_file_every_time() {
        let (url, seen) = serve(
            200,
            r#"{"AccessKeyId":"POD","SecretAccessKey":"s","Token":"t","Expiration":"2099-01-01T00:00:00Z"}"#,
        )
        .await;
        CONTAINER_URL.set(format!("{url}/v1/credentials")).unwrap();
        let file = token_dir().join("pod-identity");
        std::fs::write(&file, "  first-token\n").unwrap();
        let c = CredentialChain::with_env(env_container_file)
            .get()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c.access_key, "POD");
        std::fs::write(&file, "second-token\n").unwrap();
        CredentialChain::with_env(env_container_file)
            .get()
            .await
            .unwrap();
        // The inline token still works without a file.
        CredentialChain::with_env(env_container_inline)
            .get()
            .await
            .unwrap();
        let seen = seen.lock().unwrap();
        let auth: Vec<_> = seen.iter().map(|r| header(r, "authorization")).collect();
        assert_eq!(
            auth,
            [
                Some("first-token"),
                Some("second-token"),
                Some("inline-token")
            ]
        );
        assert!(seen[0].starts_with("GET /v1/credentials "), "{}", seen[0]);
    }

    static STS_URL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    static STS_FAIL_URL: std::sync::OnceLock<String> = std::sync::OnceLock::new();

    fn env_web_identity(k: &str) -> Option<String> {
        match k {
            "AWS_WEB_IDENTITY_TOKEN_FILE" => Some(token_dir().join("irsa").display().to_string()),
            "AWS_ROLE_ARN" => Some("arn:aws:iam::123456789012:role/reader".into()),
            "AWS_ROLE_SESSION_NAME" => Some("my session".into()),
            "AWS_ENDPOINT_URL_STS" => STS_URL.get().cloned(),
            // A profile with keys comes after web identity.
            other => env_files_and_keys(other).filter(|_| {
                !other.starts_with("AWS_ACCESS")
                    && !other.starts_with("AWS_SECRET")
                    && !other.starts_with("AWS_SESSION")
            }),
        }
    }

    fn env_web_identity_failing(k: &str) -> Option<String> {
        match k {
            "AWS_ENDPOINT_URL_STS" => STS_FAIL_URL.get().cloned(),
            other => env_web_identity(other),
        }
    }

    fn env_web_identity_and_keys(k: &str) -> Option<String> {
        env_web_identity(k).or_else(|| env_keys(k))
    }

    const STS_OK: &str = r#"<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleWithWebIdentityResult>
    <SubjectFromWebIdentityToken>system:serviceaccount:ns:sa</SubjectFromWebIdentityToken>
    <Credentials>
      <SessionToken>FwoG&amp;tok</SessionToken>
      <SecretAccessKey>wJalr</SecretAccessKey>
      <Expiration>2099-01-01T00:00:00Z</Expiration>
      <AccessKeyId>ASIAIRSA</AccessKeyId>
    </Credentials>
  </AssumeRoleWithWebIdentityResult>
</AssumeRoleWithWebIdentityResponse>"#;

    #[tokio::test]
    async fn web_identity_assumes_the_role_through_sts_before_the_profile() {
        let (url, seen) = serve(200, STS_OK).await;
        STS_URL.set(format!("{url}/")).unwrap();
        std::fs::write(token_dir().join("irsa"), "eyJhbGciOi.jwt+/=\n").unwrap();
        let c = CredentialChain::with_env(env_web_identity)
            .get()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c.access_key, "ASIAIRSA");
        assert_eq!(c.secret_key, "wJalr");
        assert_eq!(c.session_token.as_deref(), Some("FwoG&tok"));
        assert!(c.expires_at_ms.is_some());
        {
            let seen = seen.lock().unwrap();
            assert_eq!(seen.len(), 1);
            let req = &seen[0];
            assert!(req.starts_with("POST / "), "{req}");
            assert!(header(req, "authorization").is_none(), "unsigned: {req}");
            let body = req.split("\r\n\r\n").nth(1).unwrap();
            for part in [
                "Action=AssumeRoleWithWebIdentity",
                "Version=2011-06-15",
                "RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Freader",
                "RoleSessionName=my%20session",
                "WebIdentityToken=eyJhbGciOi.jwt%2B%2F%3D",
            ] {
                assert!(body.split('&').any(|p| p == part), "{part} in {body}");
            }
        }
        // Environment keys still come first.
        let c = CredentialChain::with_env(env_web_identity_and_keys)
            .get()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c.access_key, "AKIDEXAMPLE");
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_refused_web_identity_says_why_without_the_token() {
        let (url, _) = serve(
            403,
            "<ErrorResponse><Error><Code>AccessDenied</Code><Message>Not authorized to perform sts:AssumeRoleWithWebIdentity</Message></Error></ErrorResponse>",
        )
        .await;
        STS_FAIL_URL.set(format!("{url}/")).unwrap();
        std::fs::write(token_dir().join("irsa"), "eyJhbGciOi.jwt+/=\n").unwrap();
        let e = CredentialChain::with_env(env_web_identity_failing)
            .get()
            .await
            .unwrap_err();
        assert_eq!(e.code(), "E_CREDENTIALS");
        let m = e.to_string();
        assert!(m.contains("AccessDenied") && m.contains("HTTP 403"), "{m}");
        assert!(!m.contains("eyJhbGciOi"), "{m}");
    }

    #[test]
    fn sts_xml() {
        let c = parse_sts_creds(STS_OK).unwrap();
        assert_eq!(c.access_key, "ASIAIRSA");
        assert!(parse_sts_creds("<x/>").is_err());
    }

    struct Source {
        calls: Arc<std::sync::atomic::AtomicU32>,
        fail: bool,
    }

    #[async_trait]
    impl CredentialSource for Source {
        async fn fetch(&self) -> Result<Credentials> {
            let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail {
                return Err(CoreError::AccessDenied("catalog said no".into()));
            }
            Ok(Credentials {
                access_key: format!("NEW{n}"),
                secret_key: "s".into(),
                session_token: None,
                expires_at_ms: Some(10_000_000),
            })
        }
    }

    fn expiring(at: i64) -> Credentials {
        Credentials {
            access_key: "OLD".into(),
            secret_key: "s".into(),
            session_token: None,
            expires_at_ms: Some(at),
        }
    }

    #[tokio::test]
    async fn vended_keys_refresh_inside_the_margin() {
        let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let src = Source {
            calls: Arc::clone(&calls),
            fail: false,
        };
        let v = Vended::refreshing(expiring(1_000_000), src);
        // Far from expiry: no fetch.
        assert_eq!(v.get_at(0).await.unwrap().access_key, "OLD");
        // Within 5 minutes: fetched once, then the new keys are kept.
        let t = 1_000_000 - 4 * 60 * 1000;
        assert_eq!(v.get_at(t).await.unwrap().access_key, "NEW0");
        assert_eq!(v.get_at(t + 1).await.unwrap().access_key, "NEW0");
        // Clones share the refreshed keys.
        assert_eq!(v.clone().get_at(t + 2).await.unwrap().access_key, "NEW0");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        // Fixed keys never refresh.
        let f = Vended::fixed(expiring(1));
        assert_eq!(f.get_at(10).await.unwrap().access_key, "OLD");
    }

    #[tokio::test]
    async fn a_failed_vended_refresh_backs_off_then_fails_at_expiry() {
        let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let n = || calls.load(std::sync::atomic::Ordering::SeqCst);
        let v = Vended::refreshing(
            expiring(1_000_000),
            Source {
                calls: Arc::clone(&calls),
                fail: true,
            },
        );
        let t = 1_000_000 - 60_000;
        assert_eq!(v.get_at(t).await.unwrap().access_key, "OLD");
        assert_eq!(n(), 1);
        // Within the backoff no new attempt; after it, another one.
        assert_eq!(v.get_at(t + 1_000).await.unwrap().access_key, "OLD");
        assert_eq!(n(), 1);
        assert_eq!(v.get_at(t + 31_000).await.unwrap().access_key, "OLD");
        assert_eq!(n(), 2);
        let e = v.get_at(1_000_001).await.unwrap_err();
        assert_eq!(n(), 3);
        assert_eq!(e.code(), "E_CREDENTIALS");
        assert!(e.to_string().contains("catalog said no"), "{e}");
    }
}
