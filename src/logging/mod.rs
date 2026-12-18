#[cfg(feature = "azure-logs")]
pub mod app_insights;
#[cfg(feature = "azure-logs")]
pub mod azure_auth;
#[cfg(feature = "azure-storage-logs")]
pub mod azure_storage_sink;
pub mod file_sink;
#[cfg(feature = "azure-logs")]
pub mod log_analytics_dcr;
pub mod summary;

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tracing::Subscriber;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{EnvFilter, Layer, fmt as tfmt, prelude::*};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl fmt::Display for LogFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text => f.write_str("text"),
            Self::Json => f.write_str("json"),
        }
    }
}

impl FromStr for LogFormat {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "text" | "plain" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => bail!("Invalid log format '{}'. Expected: text, json", other),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LogEvent {
    pub timestamp: DateTime<Utc>,
    pub level: String,
    pub target: String,
    pub message: String,
    pub fields: BTreeMap<String, Value>,
    pub run_id: String,
    pub host: String,
    pub service: String,
}

#[async_trait]
pub trait LogSink: Send + Sync {
    fn name(&self) -> &'static str;
    async fn flush_batch(&self, events: Vec<LogEvent>) -> Result<()>;
}

#[derive(Debug, Clone, Copy)]
pub struct AsyncBatchConfig {
    pub channel_capacity: usize,
    pub batch_size: usize,
    pub flush_interval: Duration,
    pub shutdown_timeout: Duration,
}

impl Default for AsyncBatchConfig {
    fn default() -> Self {
        Self {
            channel_capacity: 4096,
            batch_size: 100,
            flush_interval: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(10),
        }
    }
}

pub fn generate_run_id() -> String {
    let ts = Utc::now().format("%Y%m%dT%H%M%SZ");
    let pid = std::process::id();
    let rand_bits = RandomState::new().build_hasher().finish() as u32;
    format!("{}-{}-{:08x}", ts, pid, rand_bits)
}

pub fn detect_hostname() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown-host".to_string())
}

pub fn should_ignore_target(target: &str) -> bool {
    const IGNORED_PREFIXES: &[&str] = &[
        "rust_sql_extractor::logging",
        "reqwest",
        "hyper",
        "h2",
        "rustls",
        "object_store",
    ];
    IGNORED_PREFIXES.iter().any(|prefix| {
        target
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
    })
}

enum BatchMsg {
    Event(LogEvent),
    Shutdown(oneshot::Sender<()>),
}

pub struct AsyncBatchSinkHandle {
    tx: mpsc::Sender<BatchMsg>,
    dropped: Arc<AtomicU64>,
    shutdown_timeout: Duration,
    worker: tokio::task::JoinHandle<()>,
}

impl AsyncBatchSinkHandle {
    pub fn dropped_events(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub async fn shutdown(self) {
        let (done_tx, done_rx) = oneshot::channel();
        let flush_fut = async {
            if self.tx.send(BatchMsg::Shutdown(done_tx)).await.is_ok() {
                let _ = done_rx.await;
            }
        };
        if tokio::time::timeout(self.shutdown_timeout, flush_fut)
            .await
            .is_err()
        {
            eprintln!(
                "Timed out flushing log sink after {:?}",
                self.shutdown_timeout
            );
            self.worker.abort();
            return;
        }
        let _ = tokio::time::timeout(Duration::from_secs(1), self.worker).await;
    }
}

pub struct AsyncBatchLayer {
    tx: mpsc::Sender<BatchMsg>,
    dropped: Arc<AtomicU64>,
    run_id: String,
    host: String,
    service: String,
}

#[derive(Default)]
struct JsonFieldVisitor {
    message: Option<String>,
    fields: BTreeMap<String, Value>,
}

impl Visit for JsonFieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let formatted = format!("{:?}", value);
        if field.name() == "message" {
            self.message = Some(formatted);
        } else {
            self.fields
                .insert(field.name().to_string(), Value::String(formatted));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_string());
        } else {
            self.fields
                .insert(field.name().to_string(), Value::String(value.to_string()));
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields
            .insert(field.name().to_string(), Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields
            .insert(field.name().to_string(), Value::from(value));
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        if let Ok(n) = i64::try_from(value) {
            self.fields.insert(field.name().to_string(), Value::from(n));
        } else {
            self.fields
                .insert(field.name().to_string(), Value::String(value.to_string()));
        }
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        if let Ok(n) = u64::try_from(value) {
            self.fields.insert(field.name().to_string(), Value::from(n));
        } else {
            self.fields
                .insert(field.name().to_string(), Value::String(value.to_string()));
        }
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        if let Some(num) = serde_json::Number::from_f64(value) {
            self.fields
                .insert(field.name().to_string(), Value::Number(num));
        } else {
            self.fields
                .insert(field.name().to_string(), Value::String(value.to_string()));
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields
            .insert(field.name().to_string(), Value::Bool(value));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.fields
            .insert(field.name().to_string(), Value::String(value.to_string()));
    }
}

impl<S> Layer<S> for AsyncBatchLayer
where
    S: Subscriber,
{
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        let target = meta.target();
        if should_ignore_target(target) {
            return;
        }

        let mut visitor = JsonFieldVisitor::default();
        event.record(&mut visitor);

        let log_event = LogEvent {
            timestamp: Utc::now(),
            level: meta.level().to_string(),
            target: target.to_string(),
            message: visitor.message.unwrap_or_default(),
            fields: visitor.fields,
            run_id: self.run_id.clone(),
            host: self.host.clone(),
            service: self.service.clone(),
        };

        if self.tx.try_send(BatchMsg::Event(log_event)).is_err() {
            let count = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            if count == 1 || count.is_multiple_of(1000) {
                eprintln!(
                    "Warning: log sink channel saturated; dropped {} log event(s)",
                    count
                );
            }
        }
    }
}

async fn flush_and_report(sink: &dyn LogSink, batch: &mut Vec<LogEvent>) {
    if batch.is_empty() {
        return;
    }
    let to_send = std::mem::take(batch);
    if let Err(err) = sink.flush_batch(to_send).await {
        eprintln!(
            "Warning: log sink '{}' failed to flush batch: {:#}",
            sink.name(),
            err
        );
    }
}

pub fn spawn_batch_layer(
    sink: Arc<dyn LogSink>,
    run_id: String,
    host: String,
    service: String,
    cfg: AsyncBatchConfig,
) -> (AsyncBatchLayer, AsyncBatchSinkHandle) {
    let capacity = cfg.channel_capacity.max(1);
    let batch_size = cfg.batch_size.max(1);
    let (tx, mut rx) = mpsc::channel::<BatchMsg>(capacity);
    let dropped = Arc::new(AtomicU64::new(0));

    let worker = tokio::spawn(async move {
        let mut buffer = Vec::with_capacity(batch_size);
        let mut interval = tokio::time::interval(cfg.flush_interval.max(Duration::from_millis(50)));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                maybe_msg = rx.recv() => {
                    match maybe_msg {
                        Some(BatchMsg::Event(ev)) => {
                            buffer.push(ev);
                            if buffer.len() >= batch_size {
                                flush_and_report(sink.as_ref(), &mut buffer).await;
                            }
                        }
                        Some(BatchMsg::Shutdown(ack)) => {
                            while let Ok(msg) = rx.try_recv() {
                                if let BatchMsg::Event(ev) = msg {
                                    buffer.push(ev);
                                    if buffer.len() >= batch_size {
                                        flush_and_report(sink.as_ref(), &mut buffer).await;
                                    }
                                }
                            }
                            flush_and_report(sink.as_ref(), &mut buffer).await;
                            let _ = ack.send(());
                            break;
                        }
                        None => {
                            flush_and_report(sink.as_ref(), &mut buffer).await;
                            break;
                        }
                    }
                }
                _ = interval.tick() => {
                    flush_and_report(sink.as_ref(), &mut buffer).await;
                }
            }
        }
    });

    let layer = AsyncBatchLayer {
        tx: tx.clone(),
        dropped: dropped.clone(),
        run_id,
        host,
        service,
    };
    let handle = AsyncBatchSinkHandle {
        tx,
        dropped,
        shutdown_timeout: cfg.shutdown_timeout,
        worker,
    };
    (layer, handle)
}

pub struct LoggingConfig {
    pub format: LogFormat,
    pub env_filter: Option<String>,
    pub log_file: Option<PathBuf>,
    pub extra_sinks: Vec<Arc<dyn LogSink>>,
    pub run_id: String,
    pub service: String,
    pub batch_config: AsyncBatchConfig,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            format: LogFormat::Text,
            env_filter: None,
            log_file: None,
            extra_sinks: Vec::new(),
            run_id: generate_run_id(),
            service: "sql-extractor".to_string(),
            batch_config: AsyncBatchConfig::default(),
        }
    }
}

pub struct LoggingGuard {
    run_id: String,
    handles: Vec<AsyncBatchSinkHandle>,
}

impl LoggingGuard {
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub async fn shutdown(self) {
        futures::future::join_all(self.handles.into_iter().map(|h| h.shutdown())).await;
    }
}

pub fn build_fmt_layer<S>(format: LogFormat) -> Box<dyn Layer<S> + Send + Sync>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    match format {
        LogFormat::Text => tfmt::layer().boxed(),
        LogFormat::Json => tfmt::layer().json().boxed(),
    }
}

pub fn init_logging(config: LoggingConfig) -> Result<LoggingGuard> {
    let filter = match config.env_filter.as_deref() {
        Some(spec) if !spec.trim().is_empty() => EnvFilter::try_new(spec)
            .map_err(|e| anyhow::anyhow!("Invalid log filter '{}': {}", spec, e))?,
        _ => EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| EnvFilter::new("info,buoyant_kernel=warn,datafusion=warn")),
    };

    let host = detect_hostname();
    let total_sinks = usize::from(config.log_file.is_some()) + config.extra_sinks.len();
    let mut handles = Vec::with_capacity(total_sinks);
    let mut sink_layers = Vec::with_capacity(total_sinks);

    let sinks = config
        .log_file
        .as_ref()
        .map(|p| Arc::new(file_sink::FileLogSink::new(p)) as Arc<dyn LogSink>)
        .into_iter()
        .chain(config.extra_sinks);

    for sink in sinks {
        let (layer, handle) = spawn_batch_layer(
            sink,
            config.run_id.clone(),
            host.clone(),
            config.service.clone(),
            config.batch_config,
        );
        sink_layers.push(layer);
        handles.push(handle);
    }

    let subscriber = tracing_subscriber::registry()
        .with(filter)
        .with(build_fmt_layer(config.format))
        .with(sink_layers);

    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| anyhow::anyhow!("Failed to install global tracing subscriber: {}", e))?;

    Ok(LoggingGuard {
        run_id: config.run_id,
        handles,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct RecordingSink {
        batches: Arc<Mutex<Vec<Vec<LogEvent>>>>,
        fail: bool,
    }

    #[async_trait]
    impl LogSink for RecordingSink {
        fn name(&self) -> &'static str {
            "recording-sink"
        }

        async fn flush_batch(&self, events: Vec<LogEvent>) -> Result<()> {
            if self.fail {
                bail!("simulated sink outage");
            }
            self.batches.lock().unwrap().push(events);
            Ok(())
        }
    }

    #[test]
    fn test_log_format_parse_and_display() {
        assert_eq!(LogFormat::from_str("text").unwrap(), LogFormat::Text);
        assert_eq!(LogFormat::from_str("plain").unwrap(), LogFormat::Text);
        assert_eq!(LogFormat::from_str("JSON").unwrap(), LogFormat::Json);
        assert_eq!(LogFormat::Text.to_string(), "text");
        assert_eq!(LogFormat::Json.to_string(), "json");
        assert!(LogFormat::from_str("xml").is_err());
    }

    #[test]
    fn test_should_ignore_internal_targets() {
        assert!(should_ignore_target("rust_sql_extractor::logging"));
        assert!(should_ignore_target(
            "rust_sql_extractor::logging::app_insights"
        ));
        assert!(should_ignore_target("reqwest::connect"));
        assert!(should_ignore_target("hyper::proto::h1"));
        assert!(should_ignore_target("h2::codec"));
        assert!(should_ignore_target("rustls::client::hs"));
        assert!(should_ignore_target("object_store::azure"));
        assert!(!should_ignore_target("rust_sql_extractor::data_extractor"));
        assert!(!should_ignore_target("sql_extractor::commands::extract"));
        assert!(!should_ignore_target("reqwest_extra"));
    }

    #[test]
    fn test_generate_run_id_and_default_config() {
        let id1 = generate_run_id();
        let id2 = generate_run_id();
        assert_ne!(id1, id2);
        assert_eq!(id1.split('-').count(), 3);

        let cfg = LoggingConfig::default();
        assert_eq!(cfg.format, LogFormat::Text);
        assert!(cfg.log_file.is_none());
        assert_eq!(cfg.service, "sql-extractor");
        assert!(cfg.extra_sinks.is_empty());
        assert!(!cfg.run_id.is_empty());
        assert!(!detect_hostname().is_empty());
    }

    #[tokio::test]
    async fn test_async_batch_layer_flushes_on_size_and_shutdown_and_filters_targets() {
        let batches = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::new(RecordingSink {
            batches: batches.clone(),
            fail: false,
        });
        let cfg = AsyncBatchConfig {
            channel_capacity: 64,
            batch_size: 2,
            flush_interval: Duration::from_secs(60),
            shutdown_timeout: Duration::from_secs(2),
        };

        let (layer, handle) = spawn_batch_layer(
            sink,
            "run-123".to_string(),
            "host-a".to_string(),
            "sql-extractor".to_string(),
            cfg,
        );

        let subscriber = tracing_subscriber::registry().with(layer);
        let dispatch = tracing::Dispatch::new(subscriber);
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::info!(
                target: "rust_sql_extractor::logging::app_insights",
                "must be ignored"
            );
            tracing::info!(target: "reqwest::client", "must also be ignored");
            tracing::info!(
                target: "rust_sql_extractor::data_extractor",
                table = "dbo.Users",
                rows = 42_u64,
                "event one"
            );
            tracing::info!(
                target: "rust_sql_extractor::data_extractor",
                table = "dbo.Orders",
                rows = -5_i64,
                ratio = 0.5_f64,
                ok = true,
                "event two"
            );
            tracing::warn!(
                target: "sql_extractor::commands::extract",
                "event three flushed on shutdown"
            );
        });

        handle.shutdown().await;

        let recorded = batches.lock().unwrap();
        let flat: Vec<&LogEvent> = recorded.iter().flat_map(|b| b.iter()).collect();
        assert_eq!(flat.len(), 3);
        assert_eq!(flat[0].message, "event one");
        assert_eq!(
            flat[0].fields["table"],
            Value::String("dbo.Users".to_string())
        );
        assert_eq!(flat[0].fields["rows"], Value::from(42_u64));
        assert_eq!(flat[0].run_id, "run-123");
        assert_eq!(flat[0].host, "host-a");
        assert_eq!(flat[1].fields["rows"], Value::from(-5_i64));
        assert_eq!(flat[1].fields["ok"], Value::Bool(true));
        assert_eq!(flat[2].level, "WARN");
        assert_eq!(flat[2].message, "event three flushed on shutdown");
    }

    #[tokio::test]
    async fn test_async_batch_layer_drops_when_channel_full_and_never_panics_on_sink_error() {
        let batches = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::new(RecordingSink {
            batches,
            fail: true,
        });
        let cfg = AsyncBatchConfig {
            channel_capacity: 1,
            batch_size: 10,
            flush_interval: Duration::from_secs(60),
            shutdown_timeout: Duration::from_secs(2),
        };

        let (layer, handle) = spawn_batch_layer(
            sink,
            "run-full".to_string(),
            "host-b".to_string(),
            "sql-extractor".to_string(),
            cfg,
        );

        let subscriber = tracing_subscriber::registry().with(layer);
        let dispatch = tracing::Dispatch::new(subscriber);
        tracing::dispatcher::with_default(&dispatch, || {
            for i in 0..20 {
                tracing::info!(target: "rust_sql_extractor::data_extractor", seq = i, "flood event");
            }
        });

        assert!(handle.dropped_events() > 0);
        handle.shutdown().await;
    }

    #[test]
    fn test_build_fmt_layer_text_and_json() {
        let text_sub = tracing_subscriber::registry().with(build_fmt_layer(LogFormat::Text));
        let json_sub = tracing_subscriber::registry().with(build_fmt_layer(LogFormat::Json));
        tracing::dispatcher::with_default(&tracing::Dispatch::new(text_sub), || {
            tracing::info!("text layer dispatch");
        });
        tracing::dispatcher::with_default(&tracing::Dispatch::new(json_sub), || {
            tracing::info!("json layer dispatch");
        });
    }
}
