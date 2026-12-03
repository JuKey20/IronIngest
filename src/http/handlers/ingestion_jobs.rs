use std::collections::BTreeMap;

use laravel::auth::Auth;
use laravel::config::Section;
use laravel::http::UploadedFile;
use laravel::inertia::{self, Page, props};
use laravel::model::create;
use laravel::prelude::*;
use tracing::warn;

use crate::config::ingest::Ingest;
use crate::models::{IngestJob, IngestJobPolicy, IngestTemplate, User};
use crate::services::ingest::{ConsumerConfig, RedisStreamConsumer, validate_sql_identifier};
use crate::support::ingest::{
    ConflictResolution, ExecutionPolicy, FileFormat, FileSpec, IngestionJob, JobDestination, JobSource, StorageType,
};

use super::ingestion_job_progress::fetch_live_progress;

#[laravel::input]
#[validate(anyone)]
pub struct StoreIngestJob {
    #[validate(required, max_length(63))]
    pub target_table: String,

    #[validate(required, max_length(64))]
    pub organization_id: String,

    #[validate(required)]
    pub file_format: String,

    #[validate(max_length(1))]
    pub delimiter: Option<String>,

    pub sheet_name: Option<String>,

    #[validate(required)]
    pub conflict_resolution: String,

    pub conflict_columns: Option<String>,

    #[validate(required)]
    pub column_mapping_json: String,

    pub batch_size: Option<i64>,
    pub strict_mode: Option<bool>,
    pub max_error_threshold_percent: Option<f64>,

    #[validate(required, extensions("csv", "xlsx"), max_kilobytes(102400))]
    pub file: UploadedFile,
}

pub async fn index(auth: Auth<User>) -> laravel::Result<Page> {
    let jobs = match auth.user().await? {
        Some(user) => {
            IngestJob::query()
                .filter(IngestJob::user_id.eq(user.id))
                .order_by(IngestJob::id.desc())
                .limit(50)
                .get()
                .await?
        }
        None => {
            IngestJob::query()
                .order_by(IngestJob::id.desc())
                .limit(50)
                .get()
                .await?
        }
    };

    Ok(inertia::render("Ingest/Index", props! { jobs }))
}

pub async fn create(auth: Auth<User>, config: Section<Ingest>) -> laravel::Result<Page> {
    let templates = match auth.user().await? {
        Some(user) => {
            IngestTemplate::query()
                .filter(IngestTemplate::user_id.eq(user.id))
                .order_by(IngestTemplate::id.desc())
                .get()
                .await?
        }
        None => {
            IngestTemplate::query()
                .order_by(IngestTemplate::id.desc())
                .get()
                .await?
        }
    };

    Ok(inertia::render(
        "Ingest/Create",
        props! {
            defaultChunkSize => config.default_chunk_size,
            streamKey => &config.redis_stream_key,
            templates,
        },
    ))
}

pub async fn store(
    auth: Auth<User>,
    config: Section<Ingest>,
    Valid(form): Valid<StoreIngestJob>,
) -> laravel::Result<Redirect> {
    validate_sql_identifier(form.target_table.trim()).map_err(|_| laravel::abort(422))?;

    let column_mapping: BTreeMap<String, String> =
        serde_json::from_str(&form.column_mapping_json).map_err(|_| laravel::abort(422))?;
    if column_mapping.is_empty() {
        return Err(laravel::abort(422));
    }

    let file_format = match form.file_format.to_ascii_uppercase().as_str() {
        "XLSX" => FileFormat::Xlsx,
        _ => FileFormat::Csv,
    };

    let conflict_resolution = match form.conflict_resolution.to_ascii_uppercase().as_str() {
        "UPSERT" => ConflictResolution::Upsert,
        "SKIP" => ConflictResolution::Skip,
        _ => ConflictResolution::Insert,
    };

    let conflict_columns: Vec<String> = form
        .conflict_columns
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|col| !col.is_empty())
        .map(str::to_owned)
        .collect();

    let delimiter = form
        .delimiter
        .as_deref()
        .filter(|value| !value.is_empty())
        .unwrap_or(",")
        .to_owned();

    let source_filename = form.file.client_name().to_owned();
    let stored_path = form.file.store("ingest/uploads").await?;
    let absolute_path = laravel::config().app.storage_path(format!("app/private/{stored_path}"));

    let job_id = format!("01JED{}", chrono::Utc::now().timestamp_micros());
    let user_id = auth.user().await?.map(|user| user.id);

    let record = create!(IngestJob {
        job_id: job_id.clone(),
        user_id,
        organization_id: form.organization_id.trim().to_owned(),
        source_filename,
        storage_path: absolute_path.display().to_string(),
        file_format: match file_format {
            FileFormat::Csv => "CSV".to_owned(),
            FileFormat::Xlsx => "XLSX".to_owned(),
        },
        delimiter: delimiter.clone(),
        target_table: form.target_table.trim().to_owned(),
        conflict_resolution: match conflict_resolution {
            ConflictResolution::Insert => "INSERT".to_owned(),
            ConflictResolution::Upsert => "UPSERT".to_owned(),
            ConflictResolution::Skip => "SKIP".to_owned(),
        },
        status: "QUEUED".to_owned(),
    })
    .await?;

    let payload = IngestionJob {
        job_id: job_id.clone(),
        organization_id: record.organization_id.clone(),
        source: JobSource {
            storage_type: StorageType::File,
            endpoint: None,
            bucket: None,
            key: record.storage_path.clone(),
            region: None,
        },
        file_spec: FileSpec {
            format: file_format,
            delimiter,
            has_header: true,
            sheet_name: form.sheet_name.filter(|name| !name.trim().is_empty()),
        },
        destination: JobDestination {
            table_name: record.target_table.clone(),
            conflict_resolution,
            conflict_columns,
            column_mapping,
        },
        execution_policy: ExecutionPolicy {
            batch_size: form
                .batch_size
                .and_then(|val| usize::try_from(val).ok())
                .filter(|&val| val > 0)
                .unwrap_or(config.default_chunk_size),
            strict_mode: form.strict_mode.unwrap_or(false),
            max_error_threshold_percent: form.max_error_threshold_percent.unwrap_or(10.0).clamp(0.0, 100.0),
        },
        notification: None,
    };

    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/0".into());
    if let Ok(consumer) = RedisStreamConsumer::new(&redis_url, ConsumerConfig::from_ingest_config(&config))
        && let Err(err) = consumer.enqueue_job(&payload).await
    {
        warn!(event = "enqueue_stream_failed", job_id = %job_id, error = %err, "job persisted but Redis stream push failed");
    }

    Ok(redirect!(show, &record))
}

pub async fn show(auth: Auth<User>, job: IngestJob) -> laravel::Result<Page> {
    if let Some(user) = auth.user().await?
        && !IngestJobPolicy::view(&user, &job)
    {
        return Err(laravel::abort(404));
    }

    let progress = fetch_live_progress(&job).await;

    Ok(inertia::render("Ingest/Show", props! { job, progress }))
}
