use super::{LogEvent, LogSink};
use crate::azure_storage::path_to_url;
use anyhow::{Context, Result};
use async_trait::async_trait;
use flate2::Compression;
use flate2::write::GzEncoder;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, parse_url_opts};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone)]
pub struct AzureStorageLogConfig {
    pub base_uri: String,
    pub compress_gzip: bool,
    pub storage_options: HashMap<String, String>,
}

fn redact_uri_for_display(uri: &str) -> String {
    if let Ok(mut parsed) = url::Url::parse(uri) {
        parsed.set_query(None);
        parsed.set_fragment(None);
        return parsed.to_string();
    }
    uri.split(['?', '#']).next().unwrap_or(uri).to_string()
}

fn redact_error_text(raw: &str, raw_uri: &str, parsed_uri: Option<&str>, safe_uri: &str) -> String {
    let mut out = raw.replace(raw_uri, safe_uri);
    if let Some(p) = parsed_uri {
        out = out.replace(p, safe_uri);
    }
    out
}

impl fmt::Debug for AzureStorageLogConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted_opts: BTreeMap<&str, &str> = self
            .storage_options
            .keys()
            .map(|k| (k.as_str(), "[REDACTED]"))
            .collect();
        f.debug_struct("AzureStorageLogConfig")
            .field("base_uri", &redact_uri_for_display(&self.base_uri))
            .field("compress_gzip", &self.compress_gzip)
            .field("storage_options", &redacted_opts)
            .finish()
    }
}

pub struct AzureStorageLogSink {
    store: Arc<dyn ObjectStore>,
    base_prefix: ObjectPath,
    run_id: String,
    compress_gzip: bool,
    part_seq: AtomicU64,
}

impl AzureStorageLogSink {
    pub fn from_store(
        store: Arc<dyn ObjectStore>,
        base_prefix: ObjectPath,
        run_id: impl Into<String>,
        compress_gzip: bool,
    ) -> Self {
        Self {
            store,
            base_prefix,
            run_id: run_id.into(),
            compress_gzip,
            part_seq: AtomicU64::new(0),
        }
    }

    pub fn from_config(cfg: &AzureStorageLogConfig, run_id: impl Into<String>) -> Result<Self> {
        let safe_uri = redact_uri_for_display(&cfg.base_uri);
        let url = path_to_url(&cfg.base_uri).map_err(|e| {
            let msg = redact_error_text(&e.to_string(), &cfg.base_uri, None, &safe_uri);
            anyhow::anyhow!("Failed to parse log storage URI '{}': {}", safe_uri, msg)
        })?;
        let parsed_str = url.as_str().to_string();
        let (store, prefix) = parse_url_opts(
            &url,
            cfg.storage_options
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        )
        .map_err(|e| {
            let msg =
                redact_error_text(&e.to_string(), &cfg.base_uri, Some(&parsed_str), &safe_uri);
            anyhow::anyhow!(
                "Failed to initialize object store for '{}': {}",
                safe_uri,
                msg
            )
        })?;

        Ok(Self::from_store(
            Arc::from(store),
            prefix,
            run_id,
            cfg.compress_gzip,
        ))
    }

    pub fn blob_path(&self, dt: &str, seq: u64) -> ObjectPath {
        let ext = if self.compress_gzip {
            "jsonl.gz"
        } else {
            "jsonl"
        };
        let filename = format!("part-{:05}.{}", seq, ext);
        self.base_prefix
            .clone()
            .join(format!("dt={}", dt))
            .join(format!("run={}", self.run_id))
            .join(filename)
    }
}

fn encode_jsonl<W: Write>(mut writer: W, events: &[LogEvent]) -> Result<W> {
    for ev in events {
        serde_json::to_writer(&mut writer, ev)?;
        writer.write_all(b"\n")?;
    }
    Ok(writer)
}

#[async_trait]
impl LogSink for AzureStorageLogSink {
    fn name(&self) -> &'static str {
        "azure-storage-jsonl"
    }

    async fn flush_batch(&self, events: Vec<LogEvent>) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let dt = events[0].timestamp.format("%Y-%m-%d").to_string();
        let seq = self.part_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let path = self.blob_path(&dt, seq);

        let bytes = if self.compress_gzip {
            encode_jsonl(GzEncoder::new(Vec::new(), Compression::default()), &events)?.finish()?
        } else {
            encode_jsonl(Vec::with_capacity(events.len() * 256), &events)?
        };

        self.store
            .put(&path, PutPayload::from(bytes))
            .await
            .with_context(|| format!("Failed to upload log batch to '{}'", path))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use flate2::read::GzDecoder;
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use serde_json::Value;
    use std::collections::BTreeMap;
    use std::io::Read;

    fn sample_event(seq: u64, msg: &str) -> LogEvent {
        let mut fields = BTreeMap::new();
        fields.insert("seq".to_string(), Value::from(seq));
        LogEvent {
            timestamp: Utc.with_ymd_and_hms(2026, 12, 18, 17, 0, 0).unwrap(),
            level: "INFO".to_string(),
            target: "sql_extractor::test".to_string(),
            message: msg.to_string(),
            fields,
            run_id: "run-az-1".to_string(),
            host: "worker".to_string(),
            service: "sql-extractor".to_string(),
        }
    }

    #[tokio::test]
    async fn test_azure_storage_sink_writes_partitioned_jsonl_and_gzip_blobs() {
        let store = Arc::new(InMemory::new());
        let prefix = ObjectPath::parse("extractor-logs/prod").unwrap();

        // Uncompressed JSONL across 2 batches -> part-00001.jsonl and part-00002.jsonl
        let sink =
            AzureStorageLogSink::from_store(store.clone(), prefix.clone(), "run-az-1", false);
        assert_eq!(sink.name(), "azure-storage-jsonl");

        // Empty batch must be a no-op.
        sink.flush_batch(Vec::new()).await.unwrap();

        sink.flush_batch(vec![sample_event(1, "batch one")])
            .await
            .unwrap();
        sink.flush_batch(vec![sample_event(2, "batch two")])
            .await
            .unwrap();

        let p1 =
            ObjectPath::parse("extractor-logs/prod/dt=2026-12-18/run=run-az-1/part-00001.jsonl")
                .unwrap();
        let p2 =
            ObjectPath::parse("extractor-logs/prod/dt=2026-12-18/run=run-az-1/part-00002.jsonl")
                .unwrap();

        let bytes1 = store.get(&p1).await.unwrap().bytes().await.unwrap();
        let text1 = String::from_utf8(bytes1.to_vec()).unwrap();
        let ev1: LogEvent = serde_json::from_str(text1.trim()).unwrap();
        assert_eq!(ev1.message, "batch one");

        let bytes2 = store.get(&p2).await.unwrap().bytes().await.unwrap();
        assert!(
            String::from_utf8(bytes2.to_vec())
                .unwrap()
                .contains("batch two")
        );

        // Gzipped JSONL -> part-00001.jsonl.gz
        let gz_sink = AzureStorageLogSink::from_store(store.clone(), prefix, "run-gz-2", true);
        gz_sink
            .flush_batch(vec![sample_event(3, "gzip batch")])
            .await
            .unwrap();

        let p_gz =
            ObjectPath::parse("extractor-logs/prod/dt=2026-12-18/run=run-gz-2/part-00001.jsonl.gz")
                .unwrap();
        let gz_bytes = store.get(&p_gz).await.unwrap().bytes().await.unwrap();
        let mut dec = GzDecoder::new(&gz_bytes[..]);
        let mut plain = String::new();
        dec.read_to_string(&mut plain).unwrap();
        assert!(plain.contains("gzip batch"));

        let listed: Vec<_> = store.list(None).try_collect().await.unwrap();
        assert_eq!(listed.len(), 3);
    }

    #[test]
    fn test_from_config_parses_azure_blob_and_onelake_urls() {
        let mut opts = HashMap::new();
        opts.insert("bearer_token".to_string(), "dummy-token".to_string());
        opts.insert("use_fabric_endpoint".to_string(), "true".to_string());

        let ol_cfg = AzureStorageLogConfig {
            base_uri: "https://onelake.dfs.fabric.microsoft.com/ws/lh/Files/logs".to_string(),
            compress_gzip: true,
            storage_options: opts.clone(),
        };
        let ol_sink = AzureStorageLogSink::from_config(&ol_cfg, "run-ol").unwrap();
        assert_eq!(
            ol_sink.blob_path("2026-12-18", 1).as_ref(),
            "lh/Files/logs/dt=2026-12-18/run=run-ol/part-00001.jsonl.gz"
        );

        let blob_cfg = AzureStorageLogConfig {
            base_uri: "https://myacct.blob.core.windows.net/logs/sql-extractor".to_string(),
            compress_gzip: false,
            storage_options: HashMap::from([(
                "azure_storage_sas_token".to_string(),
                "sv=2022-11-02".to_string(),
            )]),
        };
        let blob_sink = AzureStorageLogSink::from_config(&blob_cfg, "run-blob").unwrap();
        assert_eq!(
            blob_sink.blob_path("2026-12-18", 7).as_ref(),
            "sql-extractor/dt=2026-12-18/run=run-blob/part-00007.jsonl"
        );
    }

    #[test]
    fn test_azure_storage_log_config_debug_and_errors_redact_secrets() {
        let mut opts = HashMap::new();
        opts.insert("bearer_token".to_string(), "eyJ-secret-bearer".to_string());
        opts.insert(
            "azure_storage_sas_token".to_string(),
            "sv=2022-11-02&sig=SECRET_OPT_SIG".to_string(),
        );

        let cfg = AzureStorageLogConfig {
            base_uri: "bogusscheme://unsupported/logs?sv=2022-11-02&sig=SECRET_URI_SIG#frag"
                .to_string(),
            compress_gzip: true,
            storage_options: opts,
        };

        let dbg = format!("{:?}", cfg);
        assert!(
            !dbg.contains("eyJ-secret-bearer"),
            "Debug leaked bearer token: {}",
            dbg
        );
        assert!(
            !dbg.contains("SECRET_OPT_SIG"),
            "Debug leaked SAS option: {}",
            dbg
        );
        assert!(
            !dbg.contains("SECRET_URI_SIG"),
            "Debug leaked URI sig: {}",
            dbg
        );
        assert!(!dbg.contains("#frag"), "Debug leaked URI fragment: {}", dbg);
        assert!(
            dbg.contains("[REDACTED]"),
            "Debug missing [REDACTED]: {}",
            dbg
        );
        assert!(
            dbg.contains("bogusscheme://unsupported/logs"),
            "Debug stripped base URI: {}",
            dbg
        );

        let err = match AzureStorageLogSink::from_config(&cfg, "run-err") {
            Ok(_) => panic!("expected unsupported scheme error"),
            Err(e) => e,
        };
        let err_display = format!("{}", err);
        let err_chain = format!("{:#}", err);
        assert!(
            !err_display.contains("SECRET_URI_SIG"),
            "Error leaked URI sig: {}",
            err_display
        );
        assert!(
            !err_chain.contains("SECRET_URI_SIG"),
            "Error chain leaked URI sig: {}",
            err_chain
        );
        assert!(
            !err_chain.contains("#frag"),
            "Error chain leaked fragment: {}",
            err_chain
        );
        assert!(
            !err_chain.contains("SECRET_OPT_SIG"),
            "Error chain leaked option: {}",
            err_chain
        );
    }
}
