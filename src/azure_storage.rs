use anyhow::{Result, bail};
use std::collections::HashMap;
use tracing::info;

/// Kind of Azure storage destination detected from the output URI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AzureTarget {
    /// Microsoft Fabric OneLake (`onelake.dfs.fabric.microsoft.com`)
    OneLake,
    /// Azure Data Lake Storage Gen2 / Blob (`abfss://`, `az://`, `*.dfs.core.windows.net`)
    Adls,
}

/// Credential source resolved from the environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AzureCredential {
    BearerToken,
    ServicePrincipal,
    AccountKey,
    SasToken,
    WorkloadIdentity,
    /// Nothing explicit configured: try az CLI (unless disabled), then managed identity.
    Default,
}

/// Detect whether `output_dir` points at OneLake or ADLS.
pub fn detect_azure_target(output_dir: &str) -> Option<AzureTarget> {
    let lower = output_dir.trim().to_ascii_lowercase();
    if lower.contains("onelake.dfs.fabric.microsoft.com")
        || lower.contains("onelake.blob.fabric.microsoft.com")
    {
        return Some(AzureTarget::OneLake);
    }
    let scheme_adls = ["abfss://", "abfs://", "az://", "adl://", "azure://"]
        .iter()
        .any(|s| lower.starts_with(s));
    let host_adls = lower.starts_with("https://")
        && (lower.contains(".dfs.core.windows.net") || lower.contains(".blob.core.windows.net"));
    (scheme_adls || host_adls).then_some(AzureTarget::Adls)
}

/// Build Delta/object_store storage options for Azure destinations from
/// environment variables. Pure function (env lookup injected) for testability.
///
/// Precedence:
/// 1. `AZURE_STORAGE_TOKEN` / `ONELAKE_BEARER_TOKEN` (bearer token)
/// 2. `AZURE_CLIENT_ID` + `AZURE_CLIENT_SECRET` + `AZURE_TENANT_ID` (service principal)
/// 3. `AZURE_STORAGE_ACCOUNT_KEY` (ADLS only)
/// 4. `AZURE_STORAGE_SAS_TOKEN` (ADLS only)
/// 5. `AZURE_FEDERATED_TOKEN_FILE` + client/tenant id (AKS workload identity)
/// 6. Default: az CLI / managed identity (optionally user-assigned via `AZURE_CLIENT_ID`)
pub fn storage_options_from_env(
    target: AzureTarget,
    env: &dyn Fn(&str) -> Option<String>,
) -> (HashMap<String, String>, AzureCredential) {
    let get = |k: &str| {
        env(k)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let mut opts = HashMap::new();
    if target == AzureTarget::OneLake {
        opts.insert("use_fabric_endpoint".to_string(), "true".to_string());
        opts.insert("azure_use_fabric_endpoint".to_string(), "true".to_string());
    }

    if let Some(token) = get("AZURE_STORAGE_TOKEN").or_else(|| get("ONELAKE_BEARER_TOKEN")) {
        opts.insert("bearer_token".to_string(), token);
        return (opts, AzureCredential::BearerToken);
    }

    let client_id = get("AZURE_CLIENT_ID");
    let tenant_id = get("AZURE_TENANT_ID");
    if let (Some(cid), Some(secret), Some(tid)) = (
        client_id.clone(),
        get("AZURE_CLIENT_SECRET"),
        tenant_id.clone(),
    ) {
        opts.insert("azure_client_id".to_string(), cid);
        opts.insert("azure_client_secret".to_string(), secret);
        opts.insert("azure_tenant_id".to_string(), tid);
        return (opts, AzureCredential::ServicePrincipal);
    }

    if target == AzureTarget::Adls {
        if let Some(key) = get("AZURE_STORAGE_ACCOUNT_KEY") {
            opts.insert("azure_storage_account_key".to_string(), key);
            return (opts, AzureCredential::AccountKey);
        }
        if let Some(sas) = get("AZURE_STORAGE_SAS_TOKEN") {
            opts.insert("azure_storage_sas_token".to_string(), sas);
            return (opts, AzureCredential::SasToken);
        }
    }

    if let (Some(file), Some(cid), Some(tid)) = (
        get("AZURE_FEDERATED_TOKEN_FILE"),
        client_id.clone(),
        tenant_id,
    ) {
        opts.insert("azure_federated_token_file".to_string(), file);
        opts.insert("azure_client_id".to_string(), cid);
        opts.insert("azure_tenant_id".to_string(), tid);
        return (opts, AzureCredential::WorkloadIdentity);
    }

    // User-assigned managed identity
    if let Some(cid) = client_id {
        opts.insert("azure_client_id".to_string(), cid);
    }
    (opts, AzureCredential::Default)
}

/// Detect cloud destination and build appropriate storage options.
///
/// When no explicit credential is configured, the az CLI is tried unless
/// `SQL_EXTRACTOR_AZURE_AUTH=managed-identity`; otherwise the object store
/// falls back to the Azure managed identity endpoint (IMDS).
pub async fn build_storage_options(uri: &str) -> HashMap<String, String> {
    let Some(target) = detect_azure_target(uri) else {
        return HashMap::new();
    };
    let (mut opts, cred) = storage_options_from_env(target, &|k| std::env::var(k).ok());
    info!(
        "Azure destination {:?}: using {:?} credentials",
        target, cred
    );

    if cred == AzureCredential::Default {
        let mode = std::env::var("SQL_EXTRACTOR_AZURE_AUTH")
            .unwrap_or_default()
            .to_ascii_lowercase();
        if mode != "managed-identity" {
            match acquire_az_token().await {
                Ok(t) => {
                    info!("Bearer token acquired from az CLI");
                    opts.insert("bearer_token".to_string(), t);
                }
                Err(e) if mode == "az-cli" => {
                    tracing::error!("az CLI authentication required but failed: {}", e);
                }
                Err(e) => {
                    info!(
                        "az CLI unavailable ({}); falling back to managed identity",
                        e
                    );
                }
            }
        }
    }
    opts
}

/// Acquire an Azure storage-scoped bearer token via `az account get-access-token`.
pub async fn acquire_az_token() -> Result<String> {
    let output = tokio::process::Command::new("az")
        .args([
            "account",
            "get-access-token",
            "--resource",
            "https://storage.azure.com/",
            "--query",
            "accessToken",
            "-o",
            "tsv",
        ])
        .output()
        .await?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("az CLI error: {}", stderr.trim());
    }

    let token = String::from_utf8(output.stdout)?.trim().to_string();
    if token.is_empty() {
        bail!("az CLI returned an empty token — are you logged in? Run `az login`.");
    }
    Ok(token)
}

/// Convert a local path or cloud URI into a [`url::Url`], translating HTTPS
/// OneLake and ADLS Gen2 DFS URLs into native `abfss://` URLs.
#[cfg(any(feature = "delta", feature = "azure-storage-logs"))]
pub fn path_to_url(path: &str) -> Result<url::Url> {
    if let Ok(url) = url::Url::parse(path)
        && url.scheme().len() > 1
        && url.scheme() != "file"
    {
        if url.scheme() == "https"
            && (url.host_str() == Some("onelake.dfs.fabric.microsoft.com")
                || url
                    .host_str()
                    .is_some_and(|h| h.ends_with(".dfs.core.windows.net")))
        {
            let host = url.host_str().unwrap_or_default();
            let path_parts: Vec<&str> = url.path().trim_start_matches('/').split('/').collect();

            if !path_parts.is_empty() && !path_parts[0].is_empty() {
                let container = path_parts[0];
                let rest_of_path = path_parts[1..].join("/");

                let abfss_str = format!("abfss://{}@{}/{}", container, host, rest_of_path);
                if let Ok(mut abfss_url) = url::Url::parse(&abfss_str) {
                    abfss_url.set_query(url.query());
                    tracing::info!("Translated HTTPS URL to native ABFSS: {}", abfss_str);
                    return Ok(abfss_url);
                }
            }
        }

        return Ok(url);
    }

    if std::path::Path::new(path).is_absolute() {
        url::Url::from_file_path(path)
            .map_err(|_| anyhow::anyhow!("Failed to convert absolute path to URL: {}", path))
    } else {
        let abs_path = std::env::current_dir()?.join(path);
        url::Url::from_file_path(&abs_path)
            .map_err(|_| anyhow::anyhow!("Failed to convert relative path to URL: {:?}", abs_path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_from<'a>(pairs: &[(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + use<'a> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| map.get(k).cloned()
    }

    #[test]
    fn detects_azure_targets() {
        use AzureTarget::*;
        assert_eq!(
            detect_azure_target("https://onelake.dfs.fabric.microsoft.com/ws/lh/Files"),
            Some(OneLake)
        );
        assert_eq!(
            detect_azure_target("abfss://ws@onelake.dfs.fabric.microsoft.com/lh"),
            Some(OneLake)
        );
        assert_eq!(
            detect_azure_target("abfss://raw@acct.dfs.core.windows.net/x"),
            Some(Adls)
        );
        assert_eq!(
            detect_azure_target("https://acct.dfs.core.windows.net/raw/x"),
            Some(Adls)
        );
        assert_eq!(detect_azure_target("az://raw/x"), Some(Adls));
        assert_eq!(detect_azure_target("./output"), None);
        assert_eq!(detect_azure_target("s3://bucket/x"), None);
    }

    #[test]
    fn service_principal_for_adls() {
        let env = env_from(&[
            ("AZURE_CLIENT_ID", "cid"),
            ("AZURE_CLIENT_SECRET", "sec"),
            ("AZURE_TENANT_ID", "tid"),
        ]);
        let (opts, cred) = storage_options_from_env(AzureTarget::Adls, &env);
        assert_eq!(cred, AzureCredential::ServicePrincipal);
        assert_eq!(opts["azure_client_secret"], "sec");
        assert!(!opts.contains_key("use_fabric_endpoint"));
    }

    #[test]
    fn onelake_always_sets_fabric_endpoint() {
        let (opts, cred) = storage_options_from_env(AzureTarget::OneLake, &env_from(&[]));
        assert_eq!(cred, AzureCredential::Default);
        assert_eq!(opts["use_fabric_endpoint"], "true");
    }

    #[test]
    fn bearer_token_takes_precedence() {
        let env = env_from(&[
            ("ONELAKE_BEARER_TOKEN", "tok"),
            ("AZURE_CLIENT_ID", "cid"),
            ("AZURE_CLIENT_SECRET", "sec"),
            ("AZURE_TENANT_ID", "tid"),
        ]);
        let (opts, cred) = storage_options_from_env(AzureTarget::OneLake, &env);
        assert_eq!(cred, AzureCredential::BearerToken);
        assert_eq!(opts["bearer_token"], "tok");
        assert!(!opts.contains_key("azure_client_secret"));
    }

    #[test]
    fn adls_account_key_and_sas_and_workload_identity() {
        let (o, c) = storage_options_from_env(
            AzureTarget::Adls,
            &env_from(&[("AZURE_STORAGE_ACCOUNT_KEY", "k")]),
        );
        assert_eq!(c, AzureCredential::AccountKey);
        assert_eq!(o["azure_storage_account_key"], "k");

        let (_, c) = storage_options_from_env(
            AzureTarget::Adls,
            &env_from(&[("AZURE_STORAGE_SAS_TOKEN", "sv=1")]),
        );
        assert_eq!(c, AzureCredential::SasToken);

        // Account key is ignored for OneLake
        let (_, c) = storage_options_from_env(
            AzureTarget::OneLake,
            &env_from(&[("AZURE_STORAGE_ACCOUNT_KEY", "k")]),
        );
        assert_eq!(c, AzureCredential::Default);

        let (o, c) = storage_options_from_env(
            AzureTarget::Adls,
            &env_from(&[
                ("AZURE_FEDERATED_TOKEN_FILE", "/var/run/token"),
                ("AZURE_CLIENT_ID", "cid"),
                ("AZURE_TENANT_ID", "tid"),
            ]),
        );
        assert_eq!(c, AzureCredential::WorkloadIdentity);
        assert_eq!(o["azure_federated_token_file"], "/var/run/token");
    }

    #[cfg(any(feature = "delta", feature = "azure-storage-logs"))]
    #[test]
    fn path_to_url_translates_https_onelake_and_dfs() {
        let ol = path_to_url("https://onelake.dfs.fabric.microsoft.com/ws/lh/Files/logs").unwrap();
        assert_eq!(
            ol.as_str(),
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/logs"
        );
        let adls = path_to_url("https://myacct.dfs.core.windows.net/raw/logs").unwrap();
        assert_eq!(
            adls.as_str(),
            "abfss://raw@myacct.dfs.core.windows.net/logs"
        );

        let ol_sas = path_to_url(
            "https://onelake.dfs.fabric.microsoft.com/ws/lh/Files/summaries/?sv=2022-11-02&sig=abc",
        )
        .unwrap();
        assert_eq!(
            ol_sas.as_str(),
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Files/summaries/?sv=2022-11-02&sig=abc"
        );
        assert_eq!(ol_sas.query(), Some("sv=2022-11-02&sig=abc"));

        let adls_sas =
            path_to_url("https://myacct.dfs.core.windows.net/raw/summaries/?sv=2022-11-02&sig=xyz")
                .unwrap();
        assert_eq!(
            adls_sas.as_str(),
            "abfss://raw@myacct.dfs.core.windows.net/summaries/?sv=2022-11-02&sig=xyz"
        );
        assert!(adls_sas.path().ends_with('/'));
    }
}
