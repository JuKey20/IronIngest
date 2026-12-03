use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::Duration;

use metrics::{counter, gauge, histogram};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::support::ingest::{IngestError, Result};

static PROMETHEUS_HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

pub fn init_prometheus_recorder() -> Result<PrometheusHandle> {
    if let Some(existing) = PROMETHEUS_HANDLE.get() {
        return Ok(existing.clone());
    }

    let handle = PrometheusBuilder::new()
        .install_recorder()
        .map_err(|err| IngestError::TransientStorage(format!("failed installing prometheus recorder: {err}")))?;

    let _ = PROMETHEUS_HANDLE.set(handle.clone());
    Ok(handle)
}

pub fn record_job_completed(success: bool) {
    let status = if success { "success" } else { "failure" };
    counter!("ironingest_jobs_total", "status" => status).increment(1);
}

pub fn record_rows_processed(table: &str, count: u64) {
    counter!("ironingest_rows_processed_total", "table" => table.to_owned()).increment(count);
}

pub fn record_batch_duration(duration: Duration) {
    histogram!("ironingest_batch_processing_duration_seconds").record(duration.as_secs_f64());
}

pub fn record_memory_allocated_bytes() -> u64 {
    let rss_bytes = sample_process_rss_bytes();
    gauge!("ironingest_memory_allocated_bytes").set(rss_bytes as f64);
    rss_bytes
}

pub fn sample_process_rss_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(statm) = std::fs::read_to_string("/proc/self/statm")
            && let Some(rss_pages_str) = statm.split_whitespace().nth(1)
            && let Ok(rss_pages) = rss_pages_str.parse::<u64>()
        {
            return rss_pages.saturating_mul(4096);
        }
    }
    0
}

pub async fn spawn_metrics_server(
    port: u16,
    handle: PrometheusHandle,
    mut shutdown: watch::Receiver<bool>,
) -> Result<SocketAddr> {
    let listener = TcpListener::bind(("0.0.0.0", port))
        .await
        .map_err(|err| IngestError::TransientStorage(format!("failed binding metrics port {port}: {err}")))?;
    let local_addr = listener
        .local_addr()
        .map_err(|err| IngestError::TransientStorage(err.to_string()))?;

    info!(event = "metrics_server_started", address = %local_addr, "Prometheus metrics endpoint listening");

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else {
                        continue;
                    };
                    let metrics_handle = handle.clone();
                    tokio::spawn(async move {
                        let mut req_buf = [0u8; 512];
                        let Ok(bytes_read) = stream.read(&mut req_buf).await else {
                            return;
                        };
                        let request_head = String::from_utf8_lossy(&req_buf[..bytes_read]);
                        let is_metrics = request_head.starts_with("GET /metrics");

                        let (status_line, content_type, body) = if is_metrics {
                            record_memory_allocated_bytes();
                            ("HTTP/1.1 200 OK", "text/plain; version=0.0.4", metrics_handle.render())
                        } else {
                            ("HTTP/1.1 404 Not Found", "text/plain", "Not Found\n".to_owned())
                        };

                        let response = format!(
                            "{status_line}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        if let Err(err) = stream.write_all(response.as_bytes()).await {
                            warn!(event = "metrics_write_error", error = %err, "failed writing metrics response");
                        }
                    });
                }
            }
        }
    });

    Ok(local_addr)
}
