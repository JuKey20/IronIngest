use thiserror::Error;

pub type Result<T> = std::result::Result<T, IngestError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCategory {
    TransientInfrastructure,
    FatalIngestion,
    NonFatalRowData,
    PolicyViolation,
}

#[derive(Debug, Error)]
pub enum IngestError {
    #[error("transient storage error: {0}")]
    TransientStorage(String),

    #[error("transient database error: {0}")]
    TransientDatabase(String),

    #[error("transient redis error: {0}")]
    TransientRedis(String),

    #[error("invalid job payload: {0}")]
    InvalidPayload(String),

    #[error("invalid storage source: {0}")]
    InvalidSource(String),

    #[error("source file not found: {0}")]
    SourceNotFound(String),

    #[error("corrupt or unreadable input file: {0}")]
    CorruptFile(String),

    #[error("invalid SQL identifier '{identifier}': {reason}")]
    InvalidSqlIdentifier { identifier: String, reason: String },

    #[error("target table '{table}' schema mismatch: {reason}")]
    SchemaMismatch { table: String, reason: String },

    #[error("database write rejected: {0}")]
    DatabaseRejected(String),

    #[error("row {row_number} failed validation on '{field}': {reason}")]
    RowValidation {
        row_number: u64,
        field: String,
        reason: String,
    },

    #[error("strict mode aborted job at row {row_number} on '{field}': {reason}")]
    StrictModeViolation {
        row_number: u64,
        field: String,
        reason: String,
    },

    #[error("error threshold exceeded: {error_percent:.2}% invalid rows exceeds max {max_percent:.2}%")]
    ThresholdExceeded { error_percent: f64, max_percent: f64 },

    #[error("webhook delivery failed after {attempts} attempts: {reason}")]
    WebhookFailed { attempts: u32, reason: String },
}

impl IngestError {
    pub fn category(&self) -> ErrorCategory {
        match self {
            Self::TransientStorage(_) | Self::TransientDatabase(_) | Self::TransientRedis(_) => {
                ErrorCategory::TransientInfrastructure
            }
            Self::RowValidation { .. } => ErrorCategory::NonFatalRowData,
            Self::StrictModeViolation { .. } | Self::ThresholdExceeded { .. } => ErrorCategory::PolicyViolation,
            Self::InvalidPayload(_)
            | Self::InvalidSource(_)
            | Self::SourceNotFound(_)
            | Self::CorruptFile(_)
            | Self::InvalidSqlIdentifier { .. }
            | Self::SchemaMismatch { .. }
            | Self::DatabaseRejected(_)
            | Self::WebhookFailed { .. } => ErrorCategory::FatalIngestion,
        }
    }

    pub fn is_transient(&self) -> bool {
        self.category() == ErrorCategory::TransientInfrastructure
    }

    pub fn is_fatal(&self) -> bool {
        self.category() == ErrorCategory::FatalIngestion
    }

    pub fn is_policy_violation(&self) -> bool {
        self.category() == ErrorCategory::PolicyViolation
    }
}
