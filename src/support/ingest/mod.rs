pub mod error;
pub mod payload;

pub use error::{ErrorCategory, IngestError, Result};
pub use payload::{
    ConflictResolution, ErrorReportRow, ExecutionPolicy, FileFormat, FileSpec, IngestionJob, JobArtifacts,
    JobDestination, JobMetrics, JobSource, JobStatus, JobTimestamps, NotificationConfig, ProgressSnapshot, StorageType,
    WebhookPayload,
};
