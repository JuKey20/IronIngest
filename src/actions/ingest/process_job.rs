use std::collections::HashMap;
use std::future::Future;
use std::time::Instant;

use chrono::{DateTime, SecondsFormat, Utc};
use tracing::{Instrument, error, info, warn};

use crate::services::ingest::{
    ColumnSpec, ErrorCollector, ErrorReportUploader, PostgresSink, ProgressTracker, SinkWriteResult, StorageFetcher,
    ValidatedChunk, WebhookDispatcher, check_error_threshold, record_batch_duration, record_job_completed,
    record_memory_allocated_bytes, record_rows_processed, spawn_csv_chunk_stream, spawn_xlsx_chunk_stream,
    validate_chunk_async,
};
use crate::support::ingest::{
    FileFormat, IngestError, IngestionJob, JobArtifacts, JobDestination, JobMetrics, JobStatus, JobTimestamps,
    ProgressSnapshot, Result, WebhookPayload,
};

const CHUNK_CHANNEL_CAPACITY: usize = 2;

pub trait ChunkSink: Send + Sync {
    fn introspect_table_schema(
        &self,
        table_name: &str,
    ) -> impl Future<Output = Result<HashMap<String, ColumnSpec>>> + Send;

    fn write_chunk(
        &self,
        destination: &JobDestination,
        chunk: &ValidatedChunk,
        strict_mode: bool,
    ) -> impl Future<Output = Result<SinkWriteResult>> + Send;
}

impl ChunkSink for PostgresSink {
    fn introspect_table_schema(
        &self,
        table_name: &str,
    ) -> impl Future<Output = Result<HashMap<String, ColumnSpec>>> + Send {
        PostgresSink::introspect_table_schema(self, table_name)
    }

    fn write_chunk(
        &self,
        destination: &JobDestination,
        chunk: &ValidatedChunk,
        strict_mode: bool,
    ) -> impl Future<Output = Result<SinkWriteResult>> + Send {
        PostgresSink::write_chunk(self, destination, chunk, strict_mode)
    }
}

pub struct JobDependencies<S: ChunkSink> {
    pub storage: StorageFetcher,
    pub sink: S,
    pub progress: ProgressTracker,
    pub uploader: ErrorReportUploader,
    pub webhook: WebhookDispatcher,
}

pub async fn process_job<S: ChunkSink>(
    job: &IngestionJob,
    received_at: DateTime<Utc>,
    deps: &mut JobDependencies<S>,
) -> Result<WebhookPayload> {
    let span = tracing::info_span!(
        "ingest_job",
        job_id = %job.job_id,
        organization_id = %job.organization_id,
        target_table = %job.destination.table_name
    );

    run_job(job, received_at, deps).instrument(span).await
}

async fn run_job<S: ChunkSink>(
    job: &IngestionJob,
    received_at: DateTime<Utc>,
    deps: &mut JobDependencies<S>,
) -> Result<WebhookPayload> {
    let started_at = Utc::now();
    let timer = Instant::now();

    info!(event = "ingest_job_started", source = %job.source.uri(), "starting ingestion job");

    job.validate_contract()?;

    let outcome = execute_pipeline(job, deps).await;

    match outcome {
        Ok((stats, error_collector)) => {
            let artifacts = match error_collector.finish()? {
                Some(artifact) => deps.uploader.upload(&job.job_id, &job.source, artifact).await?,
                None => JobArtifacts::default(),
            };

            let status = if stats.invalid_rows_skipped > 0 {
                JobStatus::CompletedWithWarnings
            } else {
                JobStatus::Completed
            };
            let status_label = match status {
                JobStatus::CompletedWithWarnings => "COMPLETED_WITH_WARNINGS",
                _ => "COMPLETED",
            };

            let _ = deps
                .progress
                .record_completion(
                    &job.job_id,
                    status_label,
                    stats.total_rows_read,
                    stats.valid_rows_inserted,
                    stats.invalid_rows_skipped,
                    artifacts.error_report_url.as_deref(),
                )
                .await;

            let payload = build_webhook_payload(job, status, received_at, started_at, timer, stats, artifacts);

            if let Some(notification) = &job.notification
                && let Err(err) = deps.webhook.dispatch(notification, &payload).await
            {
                warn!(event = "webhook_delivery_exhausted", error = %err, "webhook callback failed after retries");
            }

            record_job_completed(true);
            record_memory_allocated_bytes();
            info!(
                event = "ingest_job_completed",
                status = ?payload.status,
                total_rows_read = payload.metrics.total_rows_read,
                valid_rows_inserted = payload.metrics.valid_rows_inserted,
                invalid_rows_skipped = payload.metrics.invalid_rows_skipped,
                elapsed_ms = payload.timestamps.total_elapsed_ms,
                "ingestion job completed"
            );

            Ok(payload)
        }
        Err(err) => {
            record_job_completed(false);
            record_memory_allocated_bytes();

            if !err.is_transient() {
                let status = if matches!(err, IngestError::ThresholdExceeded { .. }) {
                    JobStatus::FailedThresholdExceeded
                } else {
                    JobStatus::Failed
                };
                let status_label = match status {
                    JobStatus::FailedThresholdExceeded => "FAILED_THRESHOLD_EXCEEDED",
                    _ => "FAILED",
                };

                let _ = deps
                    .progress
                    .record_failure(&job.job_id, status_label, &err.to_string())
                    .await;

                if let Some(notification) = &job.notification {
                    let payload = build_webhook_payload(
                        job,
                        status,
                        received_at,
                        started_at,
                        timer,
                        PipelineStats::default(),
                        JobArtifacts::default(),
                    );
                    let _ = deps.webhook.dispatch(notification, &payload).await;
                }
            }

            error!(event = "ingest_job_failed", error = %err, transient = err.is_transient(), "ingestion job failed");
            Err(err)
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct PipelineStats {
    total_rows_read: u64,
    valid_rows_inserted: u64,
    invalid_rows_skipped: u64,
}

async fn execute_pipeline<S: ChunkSink>(
    job: &IngestionJob,
    deps: &mut JobDependencies<S>,
) -> Result<(PipelineStats, ErrorCollector)> {
    let table_schema = deps.sink.introspect_table_schema(&job.destination.table_name).await?;

    let mut chunk_rx = match job.file_spec.format {
        FileFormat::Csv => {
            let reader = deps.storage.open_stream(&job.source).await?;
            spawn_csv_chunk_stream(
                reader,
                job.file_spec.clone(),
                job.execution_policy.batch_size,
                CHUNK_CHANNEL_CAPACITY,
            )
        }
        FileFormat::Xlsx => {
            let seekable = deps.storage.resolve_seekable_file(&job.source).await?;
            spawn_xlsx_chunk_stream(
                seekable,
                job.file_spec.clone(),
                job.execution_policy.batch_size,
                CHUNK_CHANNEL_CAPACITY,
            )
        }
    };

    let mut stats = PipelineStats::default();
    let mut error_collector = ErrorCollector::new();

    while let Some(chunk_result) = chunk_rx.recv().await {
        let batch_timer = Instant::now();
        let raw_chunk = chunk_result?;

        let validated = validate_chunk_async(
            raw_chunk,
            job.destination.column_mapping.clone(),
            table_schema.clone(),
            job.destination.table_name.clone(),
            job.execution_policy.clone(),
        )
        .await?;

        stats.total_rows_read += validated.total_rows;
        stats.invalid_rows_skipped += validated.errors.len() as u64;
        error_collector.extend(&validated.errors)?;

        check_error_threshold(
            stats.total_rows_read,
            stats.invalid_rows_skipped,
            job.execution_policy.max_error_threshold_percent,
        )?;

        let write_result = deps
            .sink
            .write_chunk(&job.destination, &validated, job.execution_policy.strict_mode)
            .await?;

        stats.valid_rows_inserted += write_result.rows_written;
        if !write_result.failed_rows.is_empty() {
            stats.invalid_rows_skipped += write_result.failed_rows.len() as u64;
            error_collector.extend(&write_result.failed_rows)?;
            check_error_threshold(
                stats.total_rows_read,
                stats.invalid_rows_skipped,
                job.execution_policy.max_error_threshold_percent,
            )?;
        }

        record_batch_duration(batch_timer.elapsed());
        record_rows_processed(&job.destination.table_name, validated.total_rows);
        record_memory_allocated_bytes();

        let _ = deps
            .progress
            .record_progress(
                &job.job_id,
                &ProgressSnapshot {
                    current_row: stats.total_rows_read,
                    total_rows: None,
                    percentage: 0.0,
                },
                false,
            )
            .await;
    }

    let _ = deps
        .progress
        .record_progress(
            &job.job_id,
            &ProgressSnapshot {
                current_row: stats.total_rows_read,
                total_rows: Some(stats.total_rows_read),
                percentage: 100.0,
            },
            true,
        )
        .await;

    Ok((stats, error_collector))
}

fn build_webhook_payload(
    job: &IngestionJob,
    status: JobStatus,
    received_at: DateTime<Utc>,
    started_at: DateTime<Utc>,
    timer: Instant,
    stats: PipelineStats,
    artifacts: JobArtifacts,
) -> WebhookPayload {
    let finished_at = Utc::now();
    let elapsed_ms = timer.elapsed().as_millis() as u64;
    let elapsed_secs = timer.elapsed().as_secs_f64();
    let rows_per_second = if elapsed_secs > 0.0 {
        (stats.total_rows_read as f64 / elapsed_secs * 10.0).round() / 10.0
    } else {
        0.0
    };

    WebhookPayload {
        event: "ingest.job.completed".into(),
        job_id: job.job_id.clone(),
        organization_id: job.organization_id.clone(),
        target_table: job.destination.table_name.clone(),
        status,
        timestamps: JobTimestamps {
            received_at: received_at.to_rfc3339_opts(SecondsFormat::Millis, true),
            started_at: started_at.to_rfc3339_opts(SecondsFormat::Millis, true),
            finished_at: finished_at.to_rfc3339_opts(SecondsFormat::Millis, true),
            total_elapsed_ms: elapsed_ms,
        },
        metrics: JobMetrics {
            total_rows_read: stats.total_rows_read,
            valid_rows_inserted: stats.valid_rows_inserted,
            invalid_rows_skipped: stats.invalid_rows_skipped,
            rows_per_second,
        },
        artifacts,
    }
}
