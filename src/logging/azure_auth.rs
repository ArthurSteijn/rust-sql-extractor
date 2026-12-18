use anyhow::{Context, Result, bail};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::Deserialize;
use std::fmt;
use tokio::sync::RwLock;

pub const MONITOR_SCOPE: &str = "https://monitor.azure.com/.default";
pub const MONITOR_RESOURCE: &str = "https://monitor.azure.com/";
const REFRESH_SKEW_SECS: i64 = 300; // refresh 5 minutes before expiry

#[derive(Clone)]
pub enum AzureMonitorAuth {
    StaticToken(String),
    ServicePrincipal {
        tenant_id: String,
        client_id: String,
        client_secret: String,
        token_url_override: Option<String>,
    },
    AzCli,
    ManagedIdentity {
        client_id: Option<String>,
        imds_url_override: Option<String>,
    },
    Auto {
        client_id: Option<String>,
        imds_url_override: Option<String>,
    },
}

impl fmt::Debug for AzureMonitorAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StaticToken(_) => f.debug_tuple("StaticToken").field(&"[REDACTED]").finish(),
            Self::ServicePrincipal {
                tenant_id,
                client_id,
                token_url_override,
                ..
            } => f
                .debug_struct("ServicePrincipal")
                .field("tenant_id", tenant_id)
                .field("client_id", client_id)
                .field("client_secret", &"[REDACTED]")
                .field("token_url_override", token_url_override)
                .finish(),
            Self::AzCli => f.write_str("AzCli"),
            Self::ManagedIdentity {
                client_id,
                imds_url_override,
            } => f
                .debug_struct("ManagedIdentity")
                .field("client_id", client_id)
                .field("imds_url_override", imds_url_override)
                .finish(),
            Self::Auto {
                client_id,
                imds_url_override,
            } => f
                .debug_struct("Auto")
                .field("client_id", client_id)
                .field("imds_url_override", imds_url_override)
                .finish(),
        }
    }
}

#[derive(Clone)]
struct CachedToken {
    access_token: String,
    expires_at: DateTime<Utc>,
}

pub struct AzureTokenProvider {
    auth: AzureMonitorAuth,
    client: reqwest::Client,
    cache: RwLock<Option<CachedToken>>,
}

impl fmt::Debug for AzureTokenProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureTokenProvider")
            .field("auth", &self.auth)
            .finish_non_exhaustive()
    }
}

fn percent_encode_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                out.push_str(&format!("%{:02X}", byte));
            }
        }
    }
    out
}

fn encode_form_body(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| {
            format!(
                "{}={}",
                percent_encode_component(k),
                percent_encode_component(v)
            )
        })
        .collect::<Vec<_>>()
        .join("&")
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default = "default_expires_in")]
    expires_in: u64,
}

fn default_expires_in() -> u64 {
    3600
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StringOrU64 {
    Str(String),
    Num(u64),
}

impl StringOrU64 {
    fn try_as_u64(&self) -> Option<u64> {
        match self {
            Self::Str(s) => s.trim().parse::<u64>().ok(),
            Self::Num(n) => Some(*n),
        }
    }
}

#[derive(Deserialize)]
struct ImdsTokenResponse {
    access_token: String,
    expires_in: Option<StringOrU64>,
    expires_on: Option<StringOrU64>,
}

fn safe_expires_in_secs(secs: u64) -> i64 {
    i64::try_from(secs.min(86_400 * 365)).unwrap_or(3600)
}

impl AzureTokenProvider {
    pub fn new(auth: AzureMonitorAuth) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?;
        Ok(Self {
            auth,
            client,
            cache: RwLock::new(None),
        })
    }

    pub fn resolve_auth_from_env(env: &dyn Fn(&str) -> Option<String>) -> AzureMonitorAuth {
        let get = |k: &str| {
            env(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };

        if let Some(tok) = get("AZURE_MONITOR_BEARER_TOKEN") {
            return AzureMonitorAuth::StaticToken(tok);
        }

        let tenant_id = get("AZURE_TENANT_ID");
        let client_id = get("AZURE_CLIENT_ID");
        let client_secret = get("AZURE_CLIENT_SECRET");
        if let (Some(tid), Some(cid), Some(secret)) = (tenant_id, client_id.clone(), client_secret)
        {
            return AzureMonitorAuth::ServicePrincipal {
                tenant_id: tid,
                client_id: cid,
                client_secret: secret,
                token_url_override: None,
            };
        }

        let mode = get("SQL_EXTRACTOR_AZURE_AUTH")
            .unwrap_or_default()
            .to_ascii_lowercase();
        match mode.as_str() {
            "managed-identity" => AzureMonitorAuth::ManagedIdentity {
                client_id,
                imds_url_override: None,
            },
            "az-cli" => AzureMonitorAuth::AzCli,
            _ => AzureMonitorAuth::Auto {
                client_id,
                imds_url_override: None,
            },
        }
    }

    pub fn from_env(env: &dyn Fn(&str) -> Option<String>) -> Self {
        let auth = Self::resolve_auth_from_env(env);
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            auth,
            client,
            cache: RwLock::new(None),
        }
    }

    pub fn auth(&self) -> &AzureMonitorAuth {
        &self.auth
    }

    fn is_fresh(cached: &CachedToken) -> bool {
        cached.expires_at > Utc::now() + ChronoDuration::seconds(REFRESH_SKEW_SECS)
    }

    pub async fn get_token(&self, force_refresh: bool) -> Result<String> {
        if let AzureMonitorAuth::StaticToken(ref tok) = self.auth {
            return Ok(tok.clone());
        }

        if !force_refresh
            && let Some(ref cached) = *self.cache.read().await
            && Self::is_fresh(cached)
        {
            return Ok(cached.access_token.clone());
        }

        let mut guard = self.cache.write().await;
        if !force_refresh
            && let Some(ref cached) = *guard
            && Self::is_fresh(cached)
        {
            return Ok(cached.access_token.clone());
        }

        let fresh = self.fetch_token().await?;
        let token_str = fresh.access_token.clone();
        *guard = Some(fresh);
        Ok(token_str)
    }

    async fn fetch_token(&self) -> Result<CachedToken> {
        match &self.auth {
            AzureMonitorAuth::StaticToken(tok) => Ok(CachedToken {
                access_token: tok.clone(),
                expires_at: Utc::now() + ChronoDuration::hours(24),
            }),
            AzureMonitorAuth::ServicePrincipal {
                tenant_id,
                client_id,
                client_secret,
                token_url_override,
            } => {
                let url = token_url_override.clone().unwrap_or_else(|| {
                    format!(
                        "https://login.microsoftonline.com/{}/oauth2/v2.0/token",
                        percent_encode_component(tenant_id)
                    )
                });
                let body = encode_form_body(&[
                    ("client_id", client_id),
                    ("client_secret", client_secret),
                    ("scope", MONITOR_SCOPE),
                    ("grant_type", "client_credentials"),
                ]);
                let resp = self
                    .client
                    .post(&url)
                    .header(
                        reqwest::header::CONTENT_TYPE,
                        "application/x-www-form-urlencoded",
                    )
                    .body(body)
                    .send()
                    .await
                    .context("Failed to request Entra ID service principal token")?;
                let status = resp.status();
                if !status.is_success() {
                    let err_body = resp.text().await.unwrap_or_default();
                    bail!("Entra ID token request failed ({}): {}", status, err_body);
                }
                let parsed: OAuthTokenResponse = resp.json().await?;
                if parsed.access_token.trim().is_empty() {
                    bail!("Entra ID token response contained an empty access_token");
                }
                Ok(CachedToken {
                    access_token: parsed.access_token,
                    expires_at: Utc::now()
                        + ChronoDuration::seconds(safe_expires_in_secs(parsed.expires_in)),
                })
            }
            AzureMonitorAuth::AzCli => Self::fetch_az_cli_token().await,
            AzureMonitorAuth::ManagedIdentity {
                client_id,
                imds_url_override,
            } => {
                self.fetch_imds_token(client_id.as_deref(), imds_url_override.as_deref())
                    .await
            }
            AzureMonitorAuth::Auto {
                client_id,
                imds_url_override,
            } => {
                self.fetch_token_auto_with(
                    client_id.as_deref(),
                    imds_url_override.as_deref(),
                    Self::fetch_az_cli_token,
                )
                .await
            }
        }
    }

    async fn fetch_az_cli_token() -> Result<CachedToken> {
        let mut cmd = tokio::process::Command::new("az");
        cmd.args([
            "account",
            "get-access-token",
            "--resource",
            MONITOR_RESOURCE,
            "--query",
            "accessToken",
            "-o",
            "tsv",
        ]);
        cmd.kill_on_drop(true);
        let output = tokio::time::timeout(std::time::Duration::from_secs(10), cmd.output())
            .await
            .map_err(|_| anyhow::anyhow!("`az account get-access-token` timed out after 10s"))?
            .context("Failed to invoke `az` CLI for Azure Monitor token")?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            bail!("az CLI monitor token error: {}", stderr.trim());
        }
        let token = String::from_utf8(output.stdout)?.trim().to_string();
        if token.is_empty() {
            bail!("az CLI returned an empty Azure Monitor token");
        }
        Ok(CachedToken {
            access_token: token,
            expires_at: Utc::now() + ChronoDuration::minutes(30),
        })
    }

    async fn fetch_imds_token(
        &self,
        client_id: Option<&str>,
        imds_url_override: Option<&str>,
    ) -> Result<CachedToken> {
        let base =
            imds_url_override.unwrap_or("http://169.254.169.254/metadata/identity/oauth2/token");
        let mut url = format!(
            "{}?api-version=2018-02-01&resource={}",
            base,
            percent_encode_component(MONITOR_RESOURCE)
        );
        if let Some(cid) = client_id {
            url.push_str("&client_id=");
            url.push_str(&percent_encode_component(cid));
        }
        let resp = self
            .client
            .get(&url)
            .header("Metadata", "true")
            .send()
            .await
            .context("Failed to query Azure IMDS token endpoint")?;
        let status = resp.status();
        if !status.is_success() {
            let err_body = resp.text().await.unwrap_or_default();
            bail!("Azure IMDS token request failed ({}): {}", status, err_body);
        }
        let parsed: ImdsTokenResponse = resp.json().await?;
        if parsed.access_token.trim().is_empty() {
            bail!("Azure IMDS token response contained an empty access_token");
        }
        let expires_at = if let Some(ei) = parsed.expires_in {
            Utc::now()
                + ChronoDuration::seconds(safe_expires_in_secs(ei.try_as_u64().unwrap_or(3600)))
        } else if let Some(dt) = parsed
            .expires_on
            .and_then(|eo| eo.try_as_u64())
            .and_then(|v| i64::try_from(v).ok())
            .and_then(|ts| DateTime::from_timestamp(ts, 0))
        {
            dt
        } else {
            Utc::now() + ChronoDuration::minutes(30)
        };
        Ok(CachedToken {
            access_token: parsed.access_token,
            expires_at,
        })
    }

    async fn fetch_token_auto_with<F, Fut>(
        &self,
        client_id: Option<&str>,
        imds_url_override: Option<&str>,
        az_fn: F,
    ) -> Result<CachedToken>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<CachedToken>>,
    {
        match az_fn().await {
            Ok(tok) => Ok(tok),
            Err(az_err) => {
                tracing::debug!(
                    "az CLI unavailable for Azure Monitor token ({}); falling back to Managed Identity (IMDS)",
                    az_err
                );
                self.fetch_imds_token(client_id, imds_url_override)
                    .await
                    .with_context(|| {
                        format!(
                            "Azure Monitor Auto auth failed (az CLI: {:#}; Managed Identity fallback also failed)",
                            az_err
                        )
                    })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env_from<'a>(pairs: &[(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + use<'a> {
        let map: HashMap<&'a str, &'a str> = pairs.iter().copied().collect();
        move |k| map.get(k).map(|s| (*s).to_string())
    }

    #[test]
    fn test_from_env_precedence_and_secret_redaction() {
        let sp = AzureTokenProvider::from_env(&env_from(&[
            ("AZURE_TENANT_ID", "tid-1"),
            ("AZURE_CLIENT_ID", "cid-1"),
            ("AZURE_CLIENT_SECRET", "super-secret-value"),
        ]));
        assert!(matches!(
            sp.auth(),
            AzureMonitorAuth::ServicePrincipal { .. }
        ));
        let dbg = format!("{:?}", sp.auth());
        assert!(!dbg.contains("super-secret-value"));
        assert!(dbg.contains("[REDACTED]"));

        let static_tok = AzureTokenProvider::from_env(&env_from(&[
            ("AZURE_MONITOR_BEARER_TOKEN", "raw-bearer"),
            ("AZURE_CLIENT_SECRET", "ignored"),
        ]));
        assert!(matches!(
            static_tok.auth(),
            AzureMonitorAuth::StaticToken(_)
        ));
        assert!(!format!("{:?}", static_tok.auth()).contains("raw-bearer"));

        let mi = AzureTokenProvider::from_env(&env_from(&[
            ("SQL_EXTRACTOR_AZURE_AUTH", "managed-identity"),
            ("AZURE_CLIENT_ID", "uami-1"),
        ]));
        assert!(matches!(
            mi.auth(),
            AzureMonitorAuth::ManagedIdentity {
                client_id: Some(_),
                ..
            }
        ));

        let explicit_az =
            AzureTokenProvider::from_env(&env_from(&[("SQL_EXTRACTOR_AZURE_AUTH", "az-cli")]));
        assert!(matches!(explicit_az.auth(), AzureMonitorAuth::AzCli));

        let auto_default =
            AzureTokenProvider::from_env(&env_from(&[("AZURE_CLIENT_ID", "uami-2")]));
        assert!(matches!(
            auto_default.auth(),
            AzureMonitorAuth::Auto {
                client_id: Some(cid),
                ..
            } if cid == "uami-2"
        ));
    }

    async fn spawn_token_server(
        responses: Vec<(&'static str, String)>,
    ) -> (String, tokio::sync::mpsc::UnboundedReceiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();

        tokio::spawn(async move {
            for (status, body) in responses {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut head_end = None;
                while head_end.is_none() {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        head_end = Some(pos + 4);
                    }
                }
                let he = head_end.unwrap();
                let head = String::from_utf8_lossy(&buf[..he]);
                let content_len = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                while buf.len() - he < content_len {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let full_req = String::from_utf8_lossy(&buf).into_owned();
                let _ = tx.send(full_req);
                let reply = format!(
                    "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    status,
                    body.len(),
                    body
                );
                let _ = sock.write_all(reply.as_bytes()).await;
            }
        });

        (format!("http://{}", addr), rx)
    }

    #[tokio::test]
    async fn test_service_principal_caches_and_forces_refresh() {
        let (endpoint, mut rx) = spawn_token_server(vec![
            (
                "200 OK",
                r#"{"access_token":"tok-1","expires_in":3600}"#.to_string(),
            ),
            (
                "200 OK",
                r#"{"access_token":"tok-2","expires_in":3600}"#.to_string(),
            ),
        ])
        .await;

        let provider = AzureTokenProvider::new(AzureMonitorAuth::ServicePrincipal {
            tenant_id: "tid".to_string(),
            client_id: "cid".to_string(),
            client_secret: "csec+val/=".to_string(),
            token_url_override: Some(format!("{}/oauth2/v2.0/token", endpoint)),
        })
        .unwrap();

        assert_eq!(provider.get_token(false).await.unwrap(), "tok-1");
        // Second call hits cache without hitting HTTP server
        assert_eq!(provider.get_token(false).await.unwrap(), "tok-1");
        assert_eq!(provider.get_token(true).await.unwrap(), "tok-2");

        let req1 = rx.recv().await.unwrap();
        assert!(req1.contains("POST /oauth2/v2.0/token"));
        assert!(req1.contains("client_secret=csec%2Bval%2F%3D"));
        let _req2 = rx.recv().await.unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_managed_identity_imds_fetches_token() {
        let (endpoint, mut rx) = spawn_token_server(vec![(
            "200 OK",
            r#"{"access_token":"imds-tok","expires_in":"3600"}"#.to_string(),
        )])
        .await;

        let provider = AzureTokenProvider::new(AzureMonitorAuth::ManagedIdentity {
            client_id: Some("uami-99".to_string()),
            imds_url_override: Some(format!("{}/metadata/identity/oauth2/token", endpoint)),
        })
        .unwrap();

        assert_eq!(provider.get_token(false).await.unwrap(), "imds-tok");
        let req = rx.recv().await.unwrap();
        assert!(req.contains("GET /metadata/identity/oauth2/token"));
        assert!(req.contains("client_id=uami-99"));
        assert!(req.to_ascii_lowercase().contains("metadata: true"));
    }

    #[tokio::test]
    async fn test_managed_identity_non_numeric_expires_on_falls_back_to_future_expiry() {
        let (endpoint, mut rx) = spawn_token_server(vec![(
            "200 OK",
            r#"{"access_token":"imds-bad-exp","expires_on":"bad"}"#.to_string(),
        )])
        .await;

        let provider = AzureTokenProvider::new(AzureMonitorAuth::ManagedIdentity {
            client_id: None,
            imds_url_override: Some(format!("{}/metadata/identity/oauth2/token", endpoint)),
        })
        .unwrap();

        assert_eq!(provider.get_token(false).await.unwrap(), "imds-bad-exp");
        // Second call must hit cache because non-numeric expires_on fell back to ~30m in the future
        assert_eq!(provider.get_token(false).await.unwrap(), "imds-bad-exp");
        let _req = rx.recv().await.unwrap();
        assert!(rx.try_recv().is_err());

        let cached_expiry = provider.cache.read().await.as_ref().unwrap().expires_at;
        assert!(cached_expiry > Utc::now() + ChronoDuration::minutes(20));
    }

    #[tokio::test]
    async fn test_concurrent_get_token_performs_single_flight_refresh() {
        let (endpoint, mut rx) = spawn_token_server(vec![(
            "200 OK",
            r#"{"access_token":"shared-tok","expires_in":3600}"#.to_string(),
        )])
        .await;

        let provider = std::sync::Arc::new(
            AzureTokenProvider::new(AzureMonitorAuth::ServicePrincipal {
                tenant_id: "tid".to_string(),
                client_id: "cid".to_string(),
                client_secret: "secret".to_string(),
                token_url_override: Some(format!("{}/oauth2/v2.0/token", endpoint)),
            })
            .unwrap(),
        );

        let results = futures::future::join_all((0..6).map(|_| {
            let p = std::sync::Arc::clone(&provider);
            async move { p.get_token(false).await.unwrap() }
        }))
        .await;

        assert!(results.iter().all(|t| t == "shared-tok"));
        let _req = rx.recv().await.unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_rejects_empty_and_whitespace_access_tokens_in_oauth_and_imds() {
        let (oauth_ep, _) = spawn_token_server(vec![
            (
                "200 OK",
                r#"{"access_token":"","expires_in":3600}"#.to_string(),
            ),
            (
                "200 OK",
                r#"{"access_token":"   \t\n ","expires_in":3600}"#.to_string(),
            ),
        ])
        .await;

        let sp = AzureTokenProvider::new(AzureMonitorAuth::ServicePrincipal {
            tenant_id: "tid".to_string(),
            client_id: "cid".to_string(),
            client_secret: "sec".to_string(),
            token_url_override: Some(format!("{}/oauth2/v2.0/token", oauth_ep)),
        })
        .unwrap();

        let err1 = sp.get_token(true).await.unwrap_err().to_string();
        assert!(
            err1.contains("empty access_token"),
            "unexpected error: {}",
            err1
        );
        let err2 = sp.get_token(true).await.unwrap_err().to_string();
        assert!(
            err2.contains("empty access_token"),
            "unexpected error: {}",
            err2
        );

        let (imds_ep, _) = spawn_token_server(vec![
            (
                "200 OK",
                r#"{"access_token":"","expires_in":"3600"}"#.to_string(),
            ),
            (
                "200 OK",
                r#"{"access_token":"   ","expires_in":"3600"}"#.to_string(),
            ),
        ])
        .await;

        let mi = AzureTokenProvider::new(AzureMonitorAuth::ManagedIdentity {
            client_id: None,
            imds_url_override: Some(format!("{}/metadata/identity/oauth2/token", imds_ep)),
        })
        .unwrap();

        let err3 = mi.get_token(true).await.unwrap_err().to_string();
        assert!(
            err3.contains("empty access_token"),
            "unexpected error: {}",
            err3
        );
        let err4 = mi.get_token(true).await.unwrap_err().to_string();
        assert!(
            err4.contains("empty access_token"),
            "unexpected error: {}",
            err4
        );
    }

    #[tokio::test]
    async fn test_auto_auth_prefers_az_cli_and_falls_back_to_managed_identity() {
        let (imds_ep, mut imds_rx) = spawn_token_server(vec![(
            "200 OK",
            r#"{"access_token":"imds-fallback-tok","expires_in":"3600"}"#.to_string(),
        )])
        .await;
        let imds_url = format!("{}/metadata/identity/oauth2/token", imds_ep);

        let provider = AzureTokenProvider::new(AzureMonitorAuth::Auto {
            client_id: Some("uami-auto".to_string()),
            imds_url_override: Some(imds_url.clone()),
        })
        .unwrap();

        // When az CLI succeeds, IMDS is not called.
        let tok_az = provider
            .fetch_token_auto_with(Some("uami-auto"), Some(&imds_url), || async {
                Ok(CachedToken {
                    access_token: "az-cli-tok".to_string(),
                    expires_at: Utc::now() + ChronoDuration::minutes(30),
                })
            })
            .await
            .unwrap();
        assert_eq!(tok_az.access_token, "az-cli-tok");
        assert!(imds_rx.try_recv().is_err());

        // When az CLI fails, Auto falls back to IMDS Managed Identity.
        let tok_mi = provider
            .fetch_token_auto_with(Some("uami-auto"), Some(&imds_url), || async {
                bail!("az CLI not found")
            })
            .await
            .unwrap();
        assert_eq!(tok_mi.access_token, "imds-fallback-tok");
        let req = imds_rx.recv().await.unwrap();
        assert!(req.contains("client_id=uami-auto"));
    }
}
