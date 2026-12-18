use super::azure_auth::AzureTokenProvider;
use super::{LogEvent, LogSink};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

pub const DEFAULT_DCR_STREAM: &str = "Custom-SqlExtractorLogs_CL";
pub const MAX_CHUNK_UNCOMPRESSED_BYTES: usize = 900 * 1024; // stay safely under 1 MB API cap

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogAnalyticsDcrConfig {
    pub dce_endpoint: String,
    pub dcr_immutable_id: String,
    pub stream_name: String,
}

impl LogAnalyticsDcrConfig {
    pub fn new(
        dce_endpoint: impl Into<String>,
        dcr_immutable_id: impl Into<String>,
        stream_name: Option<String>,
    ) -> Result<Self> {
        let dce = dce_endpoint.into().trim().trim_end_matches('/').to_string();
        let url = reqwest::Url::parse(&dce)
            .with_context(|| format!("Invalid Log Analytics DCE endpoint '{}'", dce))?;
        if url.scheme() != "https" && url.scheme() != "http" {
            bail!("Unsupported DCE URL scheme '{}'", url.scheme());
        }
        if !url.has_host() {
            bail!("Log Analytics DCE endpoint '{}' is missing a host", dce);
        }

        let dcr = dcr_immutable_id.into().trim().to_string();
        if dcr.is_empty() {
            bail!("Log Analytics DCR immutable ID cannot be empty");
        }
        if dcr.contains(|c: char| c.is_whitespace() || matches!(c, '/' | '?' | '#')) {
            bail!("Log Analytics DCR immutable ID contains invalid path characters");
        }

        let stream = stream_name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_DCR_STREAM.to_string());
        if stream.contains(|c: char| c.is_whitespace() || matches!(c, '/' | '?' | '#')) {
            bail!("Log Analytics stream name contains invalid path characters");
        }

        Ok(Self {
            dce_endpoint: dce,
            dcr_immutable_id: dcr,
            stream_name: stream,
        })
    }

    pub fn ingestion_url(&self) -> String {
        format!(
            "{}/dataCollectionRules/{}/streams/{}?api-version=2023-01-01",
            self.dce_endpoint, self.dcr_immutable_id, self.stream_name
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct LogAnalyticsRecord {
    pub time_generated: DateTime<Utc>,
    pub level: String,
    pub target: String,
    pub message: String,
    pub run_id: String,
    pub host: String,
    pub service: String,
    pub table_name: Option<String>,
    pub strategy: Option<String>,
    pub rows_extracted: Option<u64>,
    pub duration_ms: Option<u64>,
    pub rows_per_sec: Option<u64>,
    pub properties: BTreeMap<String, Value>,
}

pub fn map_log_event(event: &LogEvent) -> LogAnalyticsRecord {
    let mut properties = event.fields.clone();

    let take_str = |props: &mut BTreeMap<String, Value>, k: &str| -> Option<String> {
        props.remove(k).and_then(|v| match v {
            Value::Null => None,
            Value::String(s) => Some(s),
            other => Some(other.to_string()),
        })
    };
    let take_u64 = |props: &mut BTreeMap<String, Value>, k: &str| -> Option<u64> {
        match props.remove(k) {
            Some(Value::Number(n)) => n.as_u64(),
            Some(Value::String(s)) => s.parse::<u64>().ok(),
            _ => None,
        }
    };

    let table_name = take_str(&mut properties, "table");
    let strategy = take_str(&mut properties, "strategy");
    let rows_extracted = take_u64(&mut properties, "rows");
    let duration_ms = take_u64(&mut properties, "duration_ms");
    let rows_per_sec = take_u64(&mut properties, "rows_per_sec");
    properties.remove("run_id");

    LogAnalyticsRecord {
        time_generated: event.timestamp,
        level: event.level.clone(),
        target: event.target.clone(),
        message: event.message.clone(),
        run_id: event.run_id.clone(),
        host: event.host.clone(),
        service: event.service.clone(),
        table_name,
        strategy,
        rows_extracted,
        duration_ms,
        rows_per_sec,
        properties,
    }
}

fn gzip_json_array(serialized_items: &[String]) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(b"[")?;
    for (idx, item) in serialized_items.iter().enumerate() {
        if idx > 0 {
            encoder.write_all(b",")?;
        }
        encoder.write_all(item.as_bytes())?;
    }
    encoder.write_all(b"]")?;
    Ok(encoder.finish()?)
}

pub fn build_dcr_payload_chunks(
    events: &[LogEvent],
    max_uncompressed_bytes: usize,
) -> Result<Vec<Vec<u8>>> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let limit = max_uncompressed_bytes.max(1024);
    let mut chunks = Vec::new();
    let mut current: Vec<String> = Vec::new();
    let mut current_bytes = 2usize; // '[' and ']'

    for ev in events {
        let item_json = serde_json::to_string(&map_log_event(ev))?;
        let extra = item_json.len() + usize::from(!current.is_empty());

        if !current.is_empty() && current_bytes + extra > limit {
            chunks.push(gzip_json_array(&current)?);
            current.clear();
            current_bytes = 2;
        }

        current_bytes += item_json.len() + usize::from(!current.is_empty());
        current.push(item_json);
    }

    if !current.is_empty() {
        chunks.push(gzip_json_array(&current)?);
    }

    Ok(chunks)
}

/// Asynchronous HTTP ingestion sink for Azure Monitor Logs Ingestion API (DCR).
pub struct LogAnalyticsDcrSink {
    config: LogAnalyticsDcrConfig,
    token_provider: Arc<AzureTokenProvider>,
    client: reqwest::Client,
    max_attempts: usize,
    initial_backoff: Duration,
}

impl LogAnalyticsDcrSink {
    /// Creates a new [`LogAnalyticsDcrSink`] with a 10-second request timeout and 3 retry attempts.
    pub fn new(
        config: LogAnalyticsDcrConfig,
        token_provider: Arc<AzureTokenProvider>,
    ) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            config,
            token_provider,
            client,
            max_attempts: 3,
            initial_backoff: Duration::from_millis(500),
        })
    }

    /// Overrides the maximum attempt count (clamped to at least 1) and initial retry backoff.
    pub fn with_retry(mut self, max_attempts: usize, initial_backoff: Duration) -> Self {
        self.max_attempts = max_attempts.max(1);
        self.initial_backoff = initial_backoff;
        self
    }

    async fn send_chunk(&self, url: &str, gz_payload: Vec<u8>) -> Result<()> {
        let mut backoff = self.initial_backoff;
        let mut force_refresh = false;
        let mut refreshed_after_401 = false;

        for attempt in 1..=self.max_attempts {
            let token = self.token_provider.get_token(force_refresh).await?;
            force_refresh = false;

            let resp = self
                .client
                .post(url)
                .bearer_auth(&token)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .header(reqwest::header::CONTENT_ENCODING, "gzip")
                .body(gz_payload.clone())
                .send()
                .await;

            match resp {
                Ok(r) => {
                    let status = r.status();
                    if status.is_success() {
                        return Ok(());
                    }
                    if attempt < self.max_attempts
                        && status == reqwest::StatusCode::UNAUTHORIZED
                        && !refreshed_after_401
                    {
                        refreshed_after_401 = true;
                        force_refresh = true;
                        continue;
                    }
                    if attempt < self.max_attempts
                        && (status == reqwest::StatusCode::TOO_MANY_REQUESTS
                            || status.is_server_error())
                    {
                        let retry_after = r
                            .headers()
                            .get(reqwest::header::RETRY_AFTER)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|s| s.trim().parse::<u64>().ok())
                            .map(|s| Duration::from_secs(s.min(30)));
                        tokio::time::sleep(retry_after.unwrap_or(backoff)).await;
                        backoff = backoff.saturating_mul(2).min(Duration::from_secs(10));
                        continue;
                    }
                    let body = r.text().await.unwrap_or_default();
                    bail!("Log Analytics ingestion failed ({}): {}", status, body);
                }
                Err(err) if attempt < self.max_attempts => {
                    let _ = err;
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2).min(Duration::from_secs(10));
                }
                Err(err) => {
                    return Err(err).context("Failed to POST Log Analytics DCR batch");
                }
            }
        }

        unreachable!("retry loop returns on success or final error")
    }
}

#[async_trait]
impl LogSink for LogAnalyticsDcrSink {
    fn name(&self) -> &'static str {
        "azure-log-analytics-dcr"
    }

    async fn flush_batch(&self, events: Vec<LogEvent>) -> Result<()> {
        let chunks = build_dcr_payload_chunks(&events, MAX_CHUNK_UNCOMPRESSED_BYTES)?;
        if chunks.is_empty() {
            return Ok(());
        }
        let url = self.config.ingestion_url();
        for chunk in chunks {
            self.send_chunk(&url, chunk).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_extract_event(table: &str, msg: &str) -> LogEvent {
        let mut fields = BTreeMap::new();
        fields.insert("table".to_string(), Value::String(table.to_string()));
        fields.insert(
            "strategy".to_string(),
            Value::String("FullExtract".to_string()),
        );
        fields.insert("rows".to_string(), Value::from(1000_u64));
        fields.insert("duration_ms".to_string(), Value::from(250_u64));
        fields.insert("rows_per_sec".to_string(), Value::from(4000_u64));
        fields.insert("partitions".to_string(), Value::from(4_u64));
        LogEvent {
            timestamp: Utc::now(),
            level: "INFO".to_string(),
            target: "sql_extractor::commands::extract".to_string(),
            message: msg.to_string(),
            fields,
            run_id: "run-dcr-1".to_string(),
            host: "worker-1".to_string(),
            service: "sql-extractor".to_string(),
        }
    }

    #[test]
    fn test_config_and_record_mapping() {
        let cfg = LogAnalyticsDcrConfig::new(
            "https://my-dce.westeurope-1.ingest.monitor.azure.com/",
            "dcr-0123456789abcdef0123456789abcdef",
            None,
        )
        .unwrap();
        assert_eq!(
            cfg.ingestion_url(),
            "https://my-dce.westeurope-1.ingest.monitor.azure.com/dataCollectionRules/dcr-0123456789abcdef0123456789abcdef/streams/Custom-SqlExtractorLogs_CL?api-version=2023-01-01"
        );

        let rec = map_log_event(&sample_extract_event("public.orders", "extracted"));
        assert_eq!(rec.table_name.as_deref(), Some("public.orders"));
        assert_eq!(rec.strategy.as_deref(), Some("FullExtract"));
        assert_eq!(rec.rows_extracted, Some(1000));
        assert_eq!(rec.duration_ms, Some(250));
        assert_eq!(rec.rows_per_sec, Some(4000));
        assert_eq!(rec.properties["partitions"], Value::from(4_u64));
        assert!(!rec.properties.contains_key("table"));

        let json = serde_json::to_value(&rec).unwrap();
        assert!(json.get("TimeGenerated").is_some());
        assert_eq!(json["RowsExtracted"], 1000);
    }

    #[test]
    fn test_build_dcr_payload_chunks_splits_oversized_batches_under_limit() {
        use flate2::read::GzDecoder;
        use std::io::Read;

        let big_msg = "x".repeat(400);
        let events: Vec<LogEvent> = (0..5)
            .map(|i| sample_extract_event(&format!("public.t{}", i), &big_msg))
            .collect();

        let chunks = build_dcr_payload_chunks(&events, 1400).unwrap();
        assert!(
            chunks.len() >= 2,
            "expected batch to split into >= 2 chunks"
        );

        let mut total_records = 0usize;
        for gz in chunks {
            let mut dec = GzDecoder::new(&gz[..]);
            let mut plain = String::new();
            dec.read_to_string(&mut plain).unwrap();
            assert!(plain.len() <= 1400);
            let arr: Vec<LogAnalyticsRecord> = serde_json::from_str(&plain).unwrap();
            total_records += arr.len();
        }
        assert_eq!(total_records, 5);
    }

    async fn spawn_dcr_server(
        responses: Vec<(&'static str, &'static str)>,
    ) -> (
        String,
        tokio::sync::mpsc::UnboundedReceiver<(String, String, Vec<u8>)>,
    ) {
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
                let head = String::from_utf8_lossy(&buf[..he]).into_owned();
                let req_line = head.lines().next().unwrap_or_default().to_string();
                let mut content_len = 0usize;
                let mut auth_hdr = String::new();
                for line in head.lines() {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("content-length") {
                            content_len = v.trim().parse().unwrap_or(0);
                        } else if k.eq_ignore_ascii_case("authorization") {
                            auth_hdr = v.trim().to_string();
                        }
                    }
                }
                while buf.len() - he < content_len {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let req_body = buf[he..he + content_len].to_vec();
                let _ = tx.send((req_line, auth_hdr, req_body));
                let reply = format!(
                    "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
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
    async fn test_dcr_sink_refreshes_on_401_and_retries_429() {
        use super::super::azure_auth::AzureMonitorAuth;
        use flate2::read::GzDecoder;
        use std::io::Read;

        let (token_ep, _) = spawn_dcr_server(vec![
            (
                "200 OK",
                r#"{"access_token":"tok-initial","expires_in":3600}"#,
            ),
            (
                "200 OK",
                r#"{"access_token":"tok-refreshed","expires_in":3600}"#,
            ),
        ])
        .await;

        let (dce_ep, mut dcr_rx) = spawn_dcr_server(vec![
            ("401 Unauthorized", "expired"),
            ("429 Too Many Requests", "throttled"),
            ("204 No Content", ""),
        ])
        .await;

        let tp = Arc::new(
            AzureTokenProvider::new(AzureMonitorAuth::ServicePrincipal {
                tenant_id: "t".to_string(),
                client_id: "c".to_string(),
                client_secret: "s".to_string(),
                token_url_override: Some(format!("{}/token", token_ep)),
            })
            .unwrap(),
        );
        let cfg = LogAnalyticsDcrConfig::new(&dce_ep, "dcr-abc", None).unwrap();
        let sink = LogAnalyticsDcrSink::new(cfg, tp)
            .unwrap()
            .with_retry(3, Duration::from_millis(10));

        sink.flush_batch(vec![sample_extract_event("public.items", "dcr ok")])
            .await
            .unwrap();

        let (r1, a1, _) = dcr_rx.recv().await.unwrap();
        let (_r2, a2, _) = dcr_rx.recv().await.unwrap();
        let (r3, a3, body3) = dcr_rx.recv().await.unwrap();
        assert!(r1.contains(
            "/dataCollectionRules/dcr-abc/streams/Custom-SqlExtractorLogs_CL?api-version=2023-01-01"
        ));
        assert_eq!(a1, "Bearer tok-initial");
        assert_eq!(a2, "Bearer tok-refreshed");
        assert_eq!(a3, "Bearer tok-refreshed");
        assert!(r3.starts_with("POST "));

        let mut dec = GzDecoder::new(&body3[..]);
        let mut plain = String::new();
        dec.read_to_string(&mut plain).unwrap();
        let parsed: Vec<LogAnalyticsRecord> = serde_json::from_str(&plain).unwrap();
        assert_eq!(parsed[0].table_name.as_deref(), Some("public.items"));
        assert_eq!(parsed[0].message, "dcr ok");
    }

    #[tokio::test]
    async fn test_dcr_sink_retries_5xx_and_fails_with_body_when_exhausted() {
        use super::super::azure_auth::AzureMonitorAuth;

        let (dce_ep, mut dcr_rx) = spawn_dcr_server(vec![
            ("503 Service Unavailable", "temporary outage"),
            ("502 Bad Gateway", "upstream error"),
        ])
        .await;

        let tp = Arc::new(
            AzureTokenProvider::new(AzureMonitorAuth::StaticToken("tok-static".to_string()))
                .unwrap(),
        );
        let cfg = LogAnalyticsDcrConfig::new(&dce_ep, "dcr-xyz", None).unwrap();
        let sink = LogAnalyticsDcrSink::new(cfg, tp)
            .unwrap()
            .with_retry(2, Duration::from_millis(5));

        let err = sink
            .flush_batch(vec![sample_extract_event("public.items", "fail")])
            .await
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("502"), "expected status in error: {}", msg);
        assert!(
            msg.contains("upstream error"),
            "expected response body in error: {}",
            msg
        );
        assert!(dcr_rx.recv().await.is_some());
        assert!(dcr_rx.recv().await.is_some());
    }

    #[test]
    fn test_dcr_config_validates_host_and_path_segments_and_maps_null() {
        // Missing host
        assert!(
            LogAnalyticsDcrConfig::new("https://", "dcr-123", None).is_err(),
            "expected missing host error"
        );
        assert!(
            LogAnalyticsDcrConfig::new("https://:443", "dcr-123", None).is_err(),
            "expected missing host error"
        );

        // Invalid path characters in dcr_immutable_id
        for bad in ["dcr/123", "dcr?x=1", "dcr#frag", "dcr 123"] {
            assert!(
                LogAnalyticsDcrConfig::new(
                    "https://my-dce.westeurope-1.ingest.monitor.azure.com",
                    bad,
                    None,
                )
                .is_err(),
                "expected invalid dcr_id rejection for {:?}",
                bad
            );
        }

        // Invalid path characters in stream_name
        for bad in [
            "Custom/Stream",
            "Custom?Stream",
            "Custom#Stream",
            "Custom Stream",
        ] {
            assert!(
                LogAnalyticsDcrConfig::new(
                    "https://my-dce.westeurope-1.ingest.monitor.azure.com",
                    "dcr-valid",
                    Some(bad.to_string()),
                )
                .is_err(),
                "expected invalid stream_name rejection for {:?}",
                bad
            );
        }

        // Value::Null fields map to None instead of "null"
        let mut ev = sample_extract_event("public.orders", "null test");
        ev.fields.insert("table".to_string(), Value::Null);
        ev.fields.insert("strategy".to_string(), Value::Null);
        let rec = map_log_event(&ev);
        assert_eq!(rec.table_name, None);
        assert_eq!(rec.strategy, None);
    }
}
