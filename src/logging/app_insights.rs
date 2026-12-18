use super::{LogEvent, LogSink};
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::{Map, Value, json};
use std::fmt;
use std::io::Write;

const DEFAULT_INGESTION_ENDPOINT: &str = "https://dc.services.visualstudio.com";

#[derive(Clone)]
pub struct AppInsightsConfig {
    pub instrumentation_key: String,
    pub ingestion_endpoint: String,
    pub cloud_role_name: String,
}

impl fmt::Debug for AppInsightsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppInsightsConfig")
            .field("instrumentation_key", &"[REDACTED]")
            .field("ingestion_endpoint", &self.ingestion_endpoint)
            .field("cloud_role_name", &self.cloud_role_name)
            .finish()
    }
}

impl AppInsightsConfig {
    pub fn from_connection_string(
        conn_str: &str,
        cloud_role_name: impl Into<String>,
    ) -> Result<Self> {
        let mut instrumentation_key: Option<String> = None;
        let mut ingestion_endpoint: Option<String> = None;

        for segment in conn_str.split(';') {
            let trimmed = segment.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some((key, value)) = trimmed.split_once('=') else {
                continue;
            };
            let key_lower = key.trim().to_ascii_lowercase();
            let val = value.trim();
            match key_lower.as_str() {
                "instrumentationkey" if !val.is_empty() => {
                    instrumentation_key = Some(val.to_string());
                }
                "ingestionendpoint" if !val.is_empty() => {
                    ingestion_endpoint = Some(val.trim_end_matches('/').to_string());
                }
                _ => {}
            }
        }

        let instrumentation_key = instrumentation_key
            .context("APPLICATIONINSIGHTS_CONNECTION_STRING is missing InstrumentationKey")?;
        let ingestion_endpoint =
            ingestion_endpoint.unwrap_or_else(|| DEFAULT_INGESTION_ENDPOINT.to_string());

        let parsed = reqwest::Url::parse(&ingestion_endpoint).with_context(|| {
            format!(
                "Invalid Application Insights IngestionEndpoint '{}'",
                ingestion_endpoint
            )
        })?;
        if parsed.scheme() != "https" && parsed.scheme() != "http" {
            bail!(
                "Unsupported Application Insights IngestionEndpoint scheme '{}'",
                parsed.scheme()
            );
        }
        if !parsed.has_host() {
            bail!(
                "Application Insights IngestionEndpoint '{}' is missing a host",
                ingestion_endpoint
            );
        }

        let role = cloud_role_name.into();
        let cloud_role_name = if role.trim().is_empty() {
            "sql-extractor".to_string()
        } else {
            role.trim().to_string()
        };

        Ok(Self {
            instrumentation_key,
            ingestion_endpoint: ingestion_endpoint.trim_end_matches('/').to_string(),
            cloud_role_name,
        })
    }

    pub fn track_url(&self) -> String {
        format!("{}/v2/track", self.ingestion_endpoint.trim_end_matches('/'))
    }
}

fn severity_level(level: &str) -> u8 {
    match level {
        "ERROR" => 3,
        "WARN" => 2,
        "INFO" => 1,
        _ => 0,
    }
}

fn split_properties_and_measurements(
    event: &LogEvent,
    skip_key: Option<&str>,
) -> (Map<String, Value>, Map<String, Value>) {
    let mut properties = Map::new();
    let mut measurements = Map::new();

    properties.insert("target".to_string(), Value::String(event.target.clone()));
    properties.insert("run_id".to_string(), Value::String(event.run_id.clone()));

    for (k, v) in &event.fields {
        if skip_key == Some(k.as_str()) {
            continue;
        }
        match v {
            Value::Number(n) => {
                if let Some(f) = n.as_f64() {
                    if let Some(num) = serde_json::Number::from_f64(f) {
                        measurements.insert(k.clone(), Value::Number(num));
                    }
                } else {
                    properties.insert(k.clone(), Value::String(n.to_string()));
                }
            }
            Value::String(s) => {
                properties.insert(k.clone(), Value::String(s.clone()));
            }
            other => {
                properties.insert(k.clone(), Value::String(other.to_string()));
            }
        }
    }

    (properties, measurements)
}

/// Maps a [`LogEvent`] to an Application Insights Track v2 telemetry envelope JSON value.
pub fn log_event_to_envelope(event: &LogEvent, cfg: &AppInsightsConfig) -> Value {
    let time_str = event
        .timestamp
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let tags = json!({
        "ai.cloud.role": cfg.cloud_role_name,
        "ai.cloud.roleInstance": event.host,
        "ai.operation.id": event.run_id,
    });

    if let Some(Value::String(event_name)) = event.fields.get("event_name") {
        let (properties, measurements) =
            split_properties_and_measurements(event, Some("event_name"));
        return json!({
            "name": "AppEvents",
            "time": time_str,
            "iKey": cfg.instrumentation_key,
            "tags": tags,
            "data": {
                "baseType": "EventData",
                "baseData": {
                    "ver": 2,
                    "name": event_name,
                    "properties": properties,
                    "measurements": measurements,
                }
            }
        });
    }

    if event.level == "ERROR"
        && let Some(err_val) = event.fields.get("error")
    {
        let err_msg = err_val
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| err_val.to_string());
        let (mut properties, measurements) =
            split_properties_and_measurements(event, Some("error"));
        if !event.message.is_empty() {
            properties.insert(
                "logMessage".to_string(),
                Value::String(event.message.clone()),
            );
        }
        return json!({
            "name": "AppExceptions",
            "time": time_str,
            "iKey": cfg.instrumentation_key,
            "tags": tags,
            "data": {
                "baseType": "ExceptionData",
                "baseData": {
                    "ver": 2,
                    "severityLevel": severity_level(&event.level),
                    "exceptions": [{
                        "typeName": "ExtractionError",
                        "message": err_msg,
                        "hasFullStack": false
                    }],
                    "properties": properties,
                    "measurements": measurements,
                }
            }
        });
    }

    let (properties, measurements) = split_properties_and_measurements(event, None);
    let mut base_data = json!({
        "ver": 2,
        "message": event.message,
        "severityLevel": severity_level(&event.level),
        "properties": properties,
    });
    if !measurements.is_empty() {
        base_data["measurements"] = Value::Object(measurements);
    }

    json!({
        "name": "AppTraces",
        "time": time_str,
        "iKey": cfg.instrumentation_key,
        "tags": tags,
        "data": {
            "baseType": "MessageData",
            "baseData": base_data
        }
    })
}

/// Encodes a slice of [`LogEvent`] items as gzip-compressed NDJSON Track v2 envelopes.
pub fn encode_envelopes_gzip(events: &[LogEvent], cfg: &AppInsightsConfig) -> Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    for ev in events {
        let line = serde_json::to_string(&log_event_to_envelope(ev, cfg))?;
        encoder.write_all(line.as_bytes())?;
        encoder.write_all(b"\n")?;
    }
    Ok(encoder.finish()?)
}

/// Asynchronous HTTP ingestion sink for Azure Application Insights Track v2 (`/v2/track`).
pub struct AppInsightsSink {
    config: AppInsightsConfig,
    client: reqwest::Client,
    max_attempts: usize,
    initial_backoff: std::time::Duration,
}

impl AppInsightsSink {
    /// Creates a new [`AppInsightsSink`] with a 10-second request timeout and 3 retry attempts.
    pub fn new(config: AppInsightsConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()?;
        Ok(Self {
            config,
            client,
            max_attempts: 3,
            initial_backoff: std::time::Duration::from_millis(500),
        })
    }

    /// Overrides the maximum attempt count (clamped to at least 1) and initial retry backoff.
    pub fn with_retry(mut self, max_attempts: usize, initial_backoff: std::time::Duration) -> Self {
        self.max_attempts = max_attempts.max(1);
        self.initial_backoff = initial_backoff;
        self
    }
}

fn is_retryable_status(status: reqwest::StatusCode) -> bool {
    status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<std::time::Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|secs| std::time::Duration::from_secs(secs.min(30)))
}

#[async_trait]
impl LogSink for AppInsightsSink {
    fn name(&self) -> &'static str {
        "azure-app-insights"
    }

    async fn flush_batch(&self, events: Vec<LogEvent>) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let payload = encode_envelopes_gzip(&events, &self.config)?;
        let url = self.config.track_url();
        let mut backoff = self.initial_backoff;

        for attempt in 1..=self.max_attempts {
            let res = self
                .client
                .post(&url)
                .header(reqwest::header::CONTENT_TYPE, "application/x-json-stream")
                .header(reqwest::header::CONTENT_ENCODING, "gzip")
                .body(payload.clone())
                .send()
                .await;

            match res {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() || status == reqwest::StatusCode::PARTIAL_CONTENT {
                        return Ok(());
                    }
                    let retry_after = parse_retry_after(resp.headers());
                    let body = resp.text().await.unwrap_or_default();
                    if attempt < self.max_attempts && is_retryable_status(status) {
                        tokio::time::sleep(retry_after.unwrap_or(backoff)).await;
                        backoff = (backoff * 2).min(std::time::Duration::from_secs(10));
                        continue;
                    }
                    bail!(
                        "Application Insights ingestion failed with HTTP {}: {}",
                        status,
                        body
                    );
                }
                Err(err) if attempt < self.max_attempts => {
                    let _ = err;
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(std::time::Duration::from_secs(10));
                }
                Err(err) => {
                    return Err(err).context("Failed to POST Application Insights telemetry batch");
                }
            }
        }

        unreachable!("retry loop returns on success or final failure")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parses_standard_and_sovereign_connection_strings_and_redacts_debug() {
        let std_cs = "InstrumentationKey=00000000-1111-2222-3333-444444444444;IngestionEndpoint=https://westeurope-5.in.applicationinsights.azure.com/;LiveEndpoint=https://westeurope.livediagnostics.monitor.azure.com/";
        let cfg = AppInsightsConfig::from_connection_string(std_cs, "airflow-worker").unwrap();
        assert_eq!(
            cfg.instrumentation_key,
            "00000000-1111-2222-3333-444444444444"
        );
        assert_eq!(
            cfg.ingestion_endpoint,
            "https://westeurope-5.in.applicationinsights.azure.com"
        );
        assert_eq!(cfg.cloud_role_name, "airflow-worker");
        assert_eq!(
            cfg.track_url(),
            "https://westeurope-5.in.applicationinsights.azure.com/v2/track"
        );

        let dbg = format!("{:?}", cfg);
        assert!(!dbg.contains("00000000-1111-2222-3333-444444444444"));
        assert!(dbg.contains("[REDACTED]"));

        // Falls back to global ingestion endpoint when IngestionEndpoint is omitted
        let minimal_cs = "InstrumentationKey=aaaa-bbbb;";
        let min_cfg = AppInsightsConfig::from_connection_string(minimal_cs, "local-cli").unwrap();
        assert_eq!(min_cfg.ingestion_endpoint, DEFAULT_INGESTION_ENDPOINT);
        assert_eq!(
            min_cfg.track_url(),
            "https://dc.services.visualstudio.com/v2/track"
        );
    }

    #[test]
    fn test_rejects_missing_key_or_invalid_scheme() {
        assert!(
            AppInsightsConfig::from_connection_string(
                "IngestionEndpoint=https://example.in.applicationinsights.azure.com/",
                "cli"
            )
            .is_err()
        );
        assert!(
            AppInsightsConfig::from_connection_string(
                "InstrumentationKey=abc;IngestionEndpoint=ftp://invalid.host/",
                "cli"
            )
            .is_err()
        );
        assert!(
            AppInsightsConfig::from_connection_string(
                "InstrumentationKey=abc;IngestionEndpoint=https://",
                "cli"
            )
            .is_err()
        );
        assert!(
            AppInsightsConfig::from_connection_string(
                "InstrumentationKey=abc;IngestionEndpoint=https://:443",
                "cli"
            )
            .is_err()
        );
    }

    #[test]
    fn test_log_event_to_envelope_maps_events_exceptions_and_traces() {
        let cfg = AppInsightsConfig::from_connection_string(
            "InstrumentationKey=ikey-123;IngestionEndpoint=https://westus.in.applicationinsights.azure.com/",
            "sql-extractor-worker",
        )
        .unwrap();

        let mut fields = std::collections::BTreeMap::new();
        fields.insert(
            "event_name".to_string(),
            serde_json::json!("TableExtracted"),
        );
        fields.insert(
            "table".to_string(),
            serde_json::json!("public.bench_orders"),
        );
        fields.insert("rows".to_string(), serde_json::json!(10_000_000));
        fields.insert("duration_ms".to_string(), serde_json::json!(6810));
        fields.insert("rows_per_sec".to_string(), serde_json::json!(1469421));

        let custom_ev = LogEvent {
            timestamp: chrono::Utc::now(),
            level: "INFO".to_string(),
            target: "sql_extractor::commands::extract".to_string(),
            message: "public.bench_orders extracted".to_string(),
            fields,
            run_id: "run-op-1".to_string(),
            host: "docker-01".to_string(),
            service: "sql-extractor".to_string(),
        };

        let env = log_event_to_envelope(&custom_ev, &cfg);
        assert_eq!(env["name"], "AppEvents");
        assert_eq!(env["iKey"], "ikey-123");
        assert_eq!(env["tags"]["ai.cloud.role"], "sql-extractor-worker");
        assert_eq!(env["tags"]["ai.cloud.roleInstance"], "docker-01");
        assert_eq!(env["tags"]["ai.operation.id"], "run-op-1");
        assert_eq!(env["data"]["baseType"], "EventData");
        assert_eq!(env["data"]["baseData"]["name"], "TableExtracted");
        assert_eq!(
            env["data"]["baseData"]["measurements"]["rows"],
            10_000_000.0
        );
        assert_eq!(
            env["data"]["baseData"]["properties"]["table"],
            "public.bench_orders"
        );

        // Error with error field -> ExceptionData
        let mut err_fields = std::collections::BTreeMap::new();
        err_fields.insert("error".to_string(), serde_json::json!("connection reset"));
        let err_ev = LogEvent {
            timestamp: chrono::Utc::now(),
            level: "ERROR".to_string(),
            target: "sql_extractor::commands::extract".to_string(),
            message: "extract failed".to_string(),
            fields: err_fields,
            run_id: "run-op-1".to_string(),
            host: "docker-01".to_string(),
            service: "sql-extractor".to_string(),
        };
        let err_env = log_event_to_envelope(&err_ev, &cfg);
        assert_eq!(err_env["name"], "AppExceptions");
        assert_eq!(err_env["data"]["baseType"], "ExceptionData");
        assert_eq!(err_env["data"]["baseData"]["severityLevel"], 3);
        assert_eq!(
            err_env["data"]["baseData"]["exceptions"][0]["message"],
            "connection reset"
        );

        // Plain WARN log -> MessageData severityLevel 2
        let warn_ev = LogEvent {
            timestamp: chrono::Utc::now(),
            level: "WARN".to_string(),
            target: "sql_extractor::catalog".to_string(),
            message: "catalog locked briefly".to_string(),
            fields: std::collections::BTreeMap::new(),
            run_id: "run-op-1".to_string(),
            host: "docker-01".to_string(),
            service: "sql-extractor".to_string(),
        };
        let warn_env = log_event_to_envelope(&warn_ev, &cfg);
        assert_eq!(warn_env["name"], "AppTraces");
        assert_eq!(warn_env["data"]["baseType"], "MessageData");
        assert_eq!(warn_env["data"]["baseData"]["severityLevel"], 2);
        assert_eq!(
            warn_env["data"]["baseData"]["message"],
            "catalog locked briefly"
        );
    }

    #[test]
    fn test_encode_envelopes_gzip_roundtrip() {
        use flate2::read::GzDecoder;
        use std::io::Read;

        let cfg =
            AppInsightsConfig::from_connection_string("InstrumentationKey=ikey-gz", "cli").unwrap();
        let ev = LogEvent {
            timestamp: chrono::Utc::now(),
            level: "INFO".to_string(),
            target: "t".to_string(),
            message: "hello gzip".to_string(),
            fields: std::collections::BTreeMap::new(),
            run_id: "run-gz".to_string(),
            host: "h".to_string(),
            service: "sql-extractor".to_string(),
        };
        let gz = encode_envelopes_gzip(&[ev], &cfg).unwrap();
        let mut decoder = GzDecoder::new(&gz[..]);
        let mut out = String::new();
        decoder.read_to_string(&mut out).unwrap();
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 1);
        let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(parsed["data"]["baseData"]["message"], "hello gzip");
    }

    async fn spawn_mock_http_server(
        responses: Vec<(&'static str, &'static str)>,
    ) -> (
        String,
        tokio::sync::mpsc::UnboundedReceiver<(String, Vec<(String, String)>, Vec<u8>)>,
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
                let mut header_end = None;
                while header_end.is_none() {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                    }
                }
                let head_end = header_end.unwrap();
                let head_str = String::from_utf8_lossy(&buf[..head_end]);
                let mut lines = head_str.lines();
                let req_line = lines.next().unwrap_or_default().to_string();
                let mut headers = Vec::new();
                let mut content_len = 0usize;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        let kl = k.trim().to_ascii_lowercase();
                        let vt = v.trim().to_string();
                        if kl == "content-length" {
                            content_len = vt.parse().unwrap_or(0);
                        }
                        headers.push((kl, vt));
                    }
                }
                while buf.len() - head_end < content_len {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let req_body = buf[head_end..head_end + content_len].to_vec();
                let _ = tx.send((req_line, headers, req_body));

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
    async fn test_app_insights_sink_retries_503_and_sends_gzip_ndjson() {
        use flate2::read::GzDecoder;
        use std::io::Read;

        let (endpoint, mut rx) =
            spawn_mock_http_server(vec![("503 Service Unavailable", "busy"), ("200 OK", "{}")])
                .await;
        let conn = format!(
            "InstrumentationKey=ikey-live;IngestionEndpoint={}",
            endpoint
        );
        let cfg = AppInsightsConfig::from_connection_string(&conn, "test-role").unwrap();
        let sink = AppInsightsSink::new(cfg)
            .unwrap()
            .with_retry(3, std::time::Duration::from_millis(10));

        let ev = LogEvent {
            timestamp: chrono::Utc::now(),
            level: "INFO".to_string(),
            target: "sql_extractor::test".to_string(),
            message: "retry ok".to_string(),
            fields: std::collections::BTreeMap::new(),
            run_id: "run-http".to_string(),
            host: "h1".to_string(),
            service: "sql-extractor".to_string(),
        };

        sink.flush_batch(vec![ev]).await.unwrap();

        let (req1, _, _) = rx.recv().await.unwrap();
        let (req2, headers2, body2) = rx.recv().await.unwrap();
        assert!(req1.starts_with("POST /v2/track "));
        assert!(req2.starts_with("POST /v2/track "));
        assert!(
            headers2
                .iter()
                .any(|(k, v)| k == "content-encoding" && v == "gzip")
        );
        assert!(
            headers2
                .iter()
                .any(|(k, v)| k == "content-type" && v == "application/x-json-stream")
        );

        let mut dec = GzDecoder::new(&body2[..]);
        let mut plain = String::new();
        dec.read_to_string(&mut plain).unwrap();
        assert!(plain.contains("retry ok"));
    }

    #[tokio::test]
    async fn test_app_insights_sink_does_not_retry_400() {
        let (endpoint, mut rx) =
            spawn_mock_http_server(vec![("400 Bad Request", "bad payload")]).await;
        let conn = format!("InstrumentationKey=ikey-400;IngestionEndpoint={}", endpoint);
        let cfg = AppInsightsConfig::from_connection_string(&conn, "test-role").unwrap();
        let sink = AppInsightsSink::new(cfg)
            .unwrap()
            .with_retry(3, std::time::Duration::from_millis(10));

        let ev = LogEvent {
            timestamp: chrono::Utc::now(),
            level: "INFO".to_string(),
            target: "t".to_string(),
            message: "bad".to_string(),
            fields: std::collections::BTreeMap::new(),
            run_id: "r".to_string(),
            host: "h".to_string(),
            service: "s".to_string(),
        };

        let err = sink.flush_batch(vec![ev]).await.unwrap_err();
        assert!(err.to_string().contains("400"));
        let _ = rx.recv().await.unwrap();
        assert!(rx.try_recv().is_err());
    }
}
