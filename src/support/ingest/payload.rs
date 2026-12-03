use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::error::{IngestError, Result};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct IngestionJob {
    pub job_id: String,
    pub organization_id: String,
    pub source: JobSource,
    pub file_spec: FileSpec,
    pub destination: JobDestination,
    #[serde(default)]
    pub execution_policy: ExecutionPolicy,
    pub notification: Option<NotificationConfig>,
}

impl IngestionJob {
    pub fn from_json(raw: &str) -> Result<Self> {
        let job: Self = serde_json::from_str(raw).map_err(|err| IngestError::InvalidPayload(err.to_string()))?;

        job.validate_contract()?;

        Ok(job)
    }

    pub fn validate_contract(&self) -> Result<()> {
        if self.job_id.trim().is_empty() {
            return Err(IngestError::InvalidPayload("job_id cannot be empty".into()));
        }

        if self.organization_id.trim().is_empty() {
            return Err(IngestError::InvalidPayload("organization_id cannot be empty".into()));
        }

        if self.source.key.trim().is_empty() {
            return Err(IngestError::InvalidPayload("source.key cannot be empty".into()));
        }

        if self.destination.table_name.trim().is_empty() {
            return Err(IngestError::InvalidPayload(
                "destination.table_name cannot be empty".into(),
            ));
        }

        if self.destination.column_mapping.is_empty() {
            return Err(IngestError::InvalidPayload(
                "destination.column_mapping cannot be empty".into(),
            ));
        }

        if self.destination.conflict_resolution == ConflictResolution::Upsert
            && self.destination.conflict_columns.is_empty()
        {
            return Err(IngestError::InvalidPayload(
                "destination.conflict_columns is required when conflict_resolution is UPSERT".into(),
            ));
        }

        if self.execution_policy.batch_size == 0 {
            return Err(IngestError::InvalidPayload(
                "execution_policy.batch_size must be greater than zero".into(),
            ));
        }

        if !(0.0..=100.0).contains(&self.execution_policy.max_error_threshold_percent) {
            return Err(IngestError::InvalidPayload(
                "execution_policy.max_error_threshold_percent must be between 0.0 and 100.0".into(),
            ));
        }

        if self.file_spec.format == FileFormat::Csv {
            self.file_spec.delimiter_byte()?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JobSource {
    pub storage_type: StorageType,
    pub endpoint: Option<String>,
    pub bucket: Option<String>,
    pub key: String,
    pub region: Option<String>,
}

impl JobSource {
    pub fn uri(&self) -> String {
        match self.storage_type {
            StorageType::S3 => format!(
                "s3://{}/{}",
                self.bucket.as_deref().unwrap_or_default(),
                self.key.trim_start_matches('/')
            ),
            StorageType::Minio => format!(
                "minio://{}/{}",
                self.bucket.as_deref().unwrap_or_default(),
                self.key.trim_start_matches('/')
            ),
            StorageType::File => {
                if self.key.starts_with("file://") {
                    self.key.clone()
                } else {
                    format!("file://{}", self.key)
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StorageType {
    S3,
    Minio,
    File,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FileSpec {
    pub format: FileFormat,
    #[serde(default = "default_delimiter")]
    pub delimiter: String,
    #[serde(default = "default_has_header")]
    pub has_header: bool,
    pub sheet_name: Option<String>,
}

impl FileSpec {
    pub fn delimiter_byte(&self) -> Result<u8> {
        let bytes = self.delimiter.as_bytes();
        if bytes.len() != 1 {
            return Err(IngestError::InvalidPayload(format!(
                "file_spec.delimiter must be a single ASCII byte, got '{}'",
                self.delimiter
            )));
        }

        Ok(bytes[0])
    }
}

fn default_delimiter() -> String {
    ",".to_owned()
}

fn default_has_header() -> bool {
    true
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum FileFormat {
    Csv,
    Xlsx,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JobDestination {
    pub table_name: String,
    #[serde(default)]
    pub conflict_resolution: ConflictResolution,
    #[serde(default)]
    pub conflict_columns: Vec<String>,
    pub column_mapping: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum ConflictResolution {
    #[default]
    Insert,
    Upsert,
    Skip,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExecutionPolicy {
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default)]
    pub strict_mode: bool,
    #[serde(default = "default_max_error_threshold_percent")]
    pub max_error_threshold_percent: f64,
}

impl Default for ExecutionPolicy {
    fn default() -> Self {
        Self {
            batch_size: default_batch_size(),
            strict_mode: false,
            max_error_threshold_percent: default_max_error_threshold_percent(),
        }
    }
}

fn default_batch_size() -> usize {
    5000
}

fn default_max_error_threshold_percent() -> f64 {
    10.0
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NotificationConfig {
    pub webhook_url: String,
    pub secret_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ErrorReportRow {
    pub row_number: u64,
    pub failed_field: String,
    pub raw_value: String,
    pub error_reason: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum JobStatus {
    Completed,
    CompletedWithWarnings,
    Failed,
    FailedThresholdExceeded,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WebhookPayload {
    pub event: String,
    pub job_id: String,
    pub organization_id: String,
    pub target_table: String,
    pub status: JobStatus,
    pub timestamps: JobTimestamps,
    pub metrics: JobMetrics,
    pub artifacts: JobArtifacts,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JobTimestamps {
    pub received_at: String,
    pub started_at: String,
    pub finished_at: String,
    pub total_elapsed_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JobMetrics {
    pub total_rows_read: u64,
    pub valid_rows_inserted: u64,
    pub invalid_rows_skipped: u64,
    pub rows_per_second: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct JobArtifacts {
    pub error_report_url: Option<String>,
    pub checksum_sha256: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProgressSnapshot {
    pub current_row: u64,
    pub total_rows: Option<u64>,
    pub percentage: f64,
}
