use std::path::PathBuf;
use std::time::{Duration, Instant};

use aws_config::BehaviorVersion;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::primitives::ByteStream;
use redis::AsyncCommands;
use reqwest::Client as HttpClient;
use tokio::time::sleep;
use tracing::{info, warn};

use crate::config::ingest::Ingest;
use crate::support::ingest::{
    IngestError, JobArtifacts, JobSource, NotificationConfig, ProgressSnapshot, Result, StorageType, WebhookPayload,
};

use super::error_collector::ErrorReportArtifact;

const MAX_WEBHOOK_ATTEMPTS: u32 = 3;

#[derive(Debug, Clone)]
pub struct ProgressTracker {
    redis_client: Option<redis::Client>,
    min_row_interval: u64,
    min_time_interval: Duration,
    last_reported_row: u64,
    last_reported_at: Instant,
}

impl ProgressTracker {
    pub fn from_redis_url(redis_url: &str) -> Result<Self> {
        let client = redis::Client::open(redis_url)
            .map_err(|err| IngestError::TransientRedis(format!("failed initializing redis client: {err}")))?;
        Ok(Self::new(Some(client)))
    }

    pub fn noop() -> Self {
        Self::new(None)
    }

    pub fn new(redis_client: Option<redis::Client>) -> Self {
        Self {
            redis_client,
            min_row_interval: 5_000,
            min_time_interval: Duration::from_secs(2),
            last_reported_row: 0,
            last_reported_at: Instant::now() - Duration::from_secs(10),
        }
    }

    pub fn progress_key(job_id: &str) -> String {
        format!("ingest:progress:{job_id}")
    }

    pub async fn record_progress(&mut self, job_id: &str, snapshot: &ProgressSnapshot, force: bool) -> Result<()> {
        let rows_delta = snapshot.current_row.saturating_sub(self.last_reported_row);
        if !force && rows_delta < self.min_row_interval && self.last_reported_at.elapsed() < self.min_time_interval {
            return Ok(());
        }

        self.last_reported_row = snapshot.current_row;
        self.last_reported_at = Instant::now();

        let Some(client) = &self.redis_client else {
            return Ok(());
        };

        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        let key = Self::progress_key(job_id);
        let total_rows_str = snapshot
            .total_rows
            .map(|total| total.to_string())
            .unwrap_or_else(|| "0".to_owned());
        let pct_str = format!("{:.2}", snapshot.percentage);

        let _: () = conn
            .hset_multiple(
                &key,
                &[
                    ("current_row", snapshot.current_row.to_string()),
                    ("total_rows", total_rows_str),
                    ("percentage", pct_str),
                ],
            )
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        Ok(())
    }

    pub async fn record_completion(
        &self,
        job_id: &str,
        status: &str,
        total_rows: u64,
        valid_rows: u64,
        invalid_rows: u64,
        error_report_url: Option<&str>,
    ) -> Result<()> {
        let Some(client) = &self.redis_client else {
            return Ok(());
        };

        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        let key = Self::progress_key(job_id);
        let has_report = if error_report_url.is_some() { "true" } else { "false" };
        let _: () = conn
            .hset_multiple(
                &key,
                &[
                    ("status", status.to_owned()),
                    ("current_row", total_rows.to_string()),
                    ("total_rows", total_rows.to_string()),
                    ("percentage", "100.00".to_owned()),
                    ("valid_rows_inserted", valid_rows.to_string()),
                    ("invalid_rows_skipped", invalid_rows.to_string()),
                    ("error_report_available", has_report.to_owned()),
                ],
            )
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        Ok(())
    }

    pub async fn record_failure(&self, job_id: &str, status: &str, reason: &str) -> Result<()> {
        let Some(client) = &self.redis_client else {
            return Ok(());
        };

        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        let key = Self::progress_key(job_id);
        let _: () = conn
            .hset_multiple(&key, &[("status", status), ("error_reason", reason)])
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ErrorReportUploader {
    default_endpoint: Option<String>,
    force_path_style: bool,
    local_report_dir: PathBuf,
}

impl ErrorReportUploader {
    pub fn from_config(config: &Ingest) -> Self {
        Self {
            default_endpoint: config.aws_endpoint_url.clone(),
            force_path_style: config.aws_s3_force_path_style,
            local_report_dir: std::env::temp_dir().join("ironingest-reports"),
        }
    }

    pub fn with_local_dir(mut self, dir: PathBuf) -> Self {
        self.local_report_dir = dir;
        self
    }

    pub async fn upload(
        &self,
        job_id: &str,
        source: &JobSource,
        artifact: ErrorReportArtifact,
    ) -> Result<JobArtifacts> {
        let filename = format!("errors_{job_id}.csv");
        let checksum = artifact.checksum_sha256.clone();

        let report_url = match source.storage_type {
            StorageType::File => {
                tokio::fs::create_dir_all(&self.local_report_dir)
                    .await
                    .map_err(|err| IngestError::TransientStorage(err.to_string()))?;
                let destination = self.local_report_dir.join(&filename);
                tokio::fs::copy(artifact.file.path(), &destination)
                    .await
                    .map_err(|err| IngestError::TransientStorage(err.to_string()))?;
                format!("file://{}", destination.display())
            }
            StorageType::S3 | StorageType::Minio => {
                let bucket = source
                    .bucket
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| {
                        IngestError::InvalidSource("error report upload requires a non-empty bucket".into())
                    })?;
                let object_key = format!("reports/{filename}");
                let client = self.build_s3_client(source).await;
                let body = ByteStream::from_path(artifact.file.path())
                    .await
                    .map_err(|err| IngestError::TransientStorage(err.to_string()))?;

                client
                    .put_object()
                    .bucket(bucket)
                    .key(&object_key)
                    .content_type("text/csv")
                    .body(body)
                    .send()
                    .await
                    .map_err(|err| IngestError::TransientStorage(err.to_string()))?;

                let scheme = if source.storage_type == StorageType::Minio {
                    "minio"
                } else {
                    "s3"
                };
                format!("{scheme}://{bucket}/{object_key}")
            }
        };

        Ok(JobArtifacts {
            error_report_url: Some(report_url),
            checksum_sha256: Some(checksum),
        })
    }

    async fn build_s3_client(&self, source: &JobSource) -> S3Client {
        let mut loader = aws_config::defaults(BehaviorVersion::latest());
        if let Some(region) = source.region.as_deref().filter(|value| !value.is_empty()) {
            loader = loader.region(Region::new(region.to_owned()));
        }
        let sdk_config = loader.load().await;

        let mut builder = aws_sdk_s3::config::Builder::from(&sdk_config);
        let endpoint = source
            .endpoint
            .as_deref()
            .filter(|value| !value.is_empty())
            .or(self.default_endpoint.as_deref());

        if let Some(endpoint) = endpoint {
            let url = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
                endpoint.to_owned()
            } else {
                format!("https://{endpoint}")
            };
            builder = builder.endpoint_url(url);
        }

        if self.force_path_style || source.storage_type == StorageType::Minio {
            builder = builder.force_path_style(true);
        }

        S3Client::from_conf(builder.build())
    }
}

#[derive(Debug, Clone)]
pub struct WebhookDispatcher {
    client: HttpClient,
    max_attempts: u32,
    base_backoff: Duration,
}

impl Default for WebhookDispatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl WebhookDispatcher {
    pub fn new() -> Self {
        let client = HttpClient::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| HttpClient::new());

        Self {
            client,
            max_attempts: MAX_WEBHOOK_ATTEMPTS,
            base_backoff: Duration::from_secs(1),
        }
    }

    pub fn with_retry_policy(mut self, max_attempts: u32, base_backoff: Duration) -> Self {
        self.max_attempts = max_attempts.max(1);
        self.base_backoff = base_backoff;
        self
    }

    pub async fn dispatch(&self, config: &NotificationConfig, payload: &WebhookPayload) -> Result<()> {
        let mut last_error = String::new();

        for attempt in 1..=self.max_attempts {
            let mut request = self.client.post(&config.webhook_url).json(payload);
            if let Some(token) = config.secret_token.as_deref().filter(|value| !value.is_empty()) {
                request = request.header("X-IronIngest-Token", token);
            }

            match request.send().await {
                Ok(response) if response.status().is_success() => {
                    info!(
                        event = "webhook_delivered",
                        job_id = %payload.job_id,
                        attempt,
                        status = response.status().as_u16(),
                        "webhook callback delivered"
                    );
                    return Ok(());
                }
                Ok(response) => {
                    last_error = format!("HTTP {}", response.status().as_u16());
                    warn!(
                        event = "webhook_attempt_failed",
                        job_id = %payload.job_id,
                        attempt,
                        status = response.status().as_u16(),
                        "webhook returned non-2xx status"
                    );
                }
                Err(err) => {
                    last_error = err.to_string();
                    warn!(
                        event = "webhook_attempt_failed",
                        job_id = %payload.job_id,
                        attempt,
                        error = %err,
                        "webhook transport error"
                    );
                }
            }

            if attempt < self.max_attempts {
                let backoff = self.base_backoff.saturating_mul(1u32 << (attempt - 1));
                sleep(backoff).await;
            }
        }

        Err(IngestError::WebhookFailed {
            attempts: self.max_attempts,
            reason: last_error,
        })
    }
}
