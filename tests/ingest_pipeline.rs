use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use app::actions::ingest::{ChunkSink, JobDependencies, process_job};
use app::services::ingest::{
    ColumnSpec, ColumnType, ErrorReportUploader, ProgressTracker, SinkWriteResult, StorageFetcher, ValidatedChunk,
    WebhookDispatcher, init_prometheus_recorder, record_batch_duration, record_job_completed,
    record_memory_allocated_bytes, record_rows_processed, spawn_metrics_server,
};
use app::support::ingest::{
    ConflictResolution, ExecutionPolicy, FileFormat, FileSpec, IngestError, IngestionJob, JobDestination, JobSource,
    JobStatus, NotificationConfig, Result, StorageType, WebhookPayload,
};
use chrono::Utc;
use tempfile::{NamedTempFile, tempdir};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};

struct InMemorySink {
    schema: HashMap<String, ColumnSpec>,
    inserted_rows: Arc<Mutex<u64>>,
}

impl InMemorySink {
    fn new(schema: HashMap<String, ColumnSpec>) -> Self {
        Self {
            schema,
            inserted_rows: Arc::new(Mutex::new(0)),
        }
    }
}

impl ChunkSink for InMemorySink {
    async fn introspect_table_schema(&self, _table_name: &str) -> Result<HashMap<String, ColumnSpec>> {
        Ok(self.schema.clone())
    }

    async fn write_chunk(
        &self,
        _destination: &JobDestination,
        chunk: &ValidatedChunk,
        _strict_mode: bool,
    ) -> Result<SinkWriteResult> {
        let count = chunk.valid_rows.len() as u64;
        let mut guard = self.inserted_rows.lock().await;
        *guard += count;
        Ok(SinkWriteResult {
            rows_written: count,
            failed_rows: Vec::new(),
        })
    }
}

fn sample_schema() -> HashMap<String, ColumnSpec> {
    HashMap::from([
        (
            "tracking_number".into(),
            ColumnSpec {
                name: "tracking_number".into(),
                data_type: ColumnType::String,
                nullable: false,
            },
        ),
        (
            "weight_kg".into(),
            ColumnSpec {
                name: "weight_kg".into(),
                data_type: ColumnType::Float,
                nullable: false,
            },
        ),
        (
            "shipment_date".into(),
            ColumnSpec {
                name: "shipment_date".into(),
                data_type: ColumnType::Date,
                nullable: false,
            },
        ),
    ])
}

async fn spawn_mock_webhook_server(fail_before_success: u32) -> (String, Arc<AtomicU32>, Arc<Mutex<Option<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicU32::new(0));
    let received_body = Arc::new(Mutex::new(None));

    let attempts_bg = Arc::clone(&attempts);
    let body_bg = Arc::clone(&received_body);

    tokio::spawn(async move {
        for _ in 0..5 {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 8192];
            let Ok(read_len) = stream.read(&mut buf).await else {
                continue;
            };
            let req = String::from_utf8_lossy(&buf[..read_len]).to_string();
            let current = attempts_bg.fetch_add(1, Ordering::SeqCst) + 1;

            let response = if current <= fail_before_success {
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail"
            } else {
                if let Some((_, body)) = req.split_once("\r\n\r\n") {
                    *body_bg.lock().await = Some(body.to_owned());
                }
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
            };
            let _ = stream.write_all(response.as_bytes()).await;
            if current > fail_before_success {
                break;
            }
        }
    });

    (format!("http://{addr}/callback"), attempts, received_body)
}

#[tokio::test]
async fn webhook_dispatcher_retries_up_to_three_times_on_non_2xx() {
    let (url, attempts, body) = spawn_mock_webhook_server(2).await;
    let dispatcher = WebhookDispatcher::new().with_retry_policy(3, Duration::from_millis(10));

    let config = NotificationConfig {
        webhook_url: url,
        secret_token: Some("whsec_test_123".into()),
    };
    let payload = WebhookPayload {
        event: "ingest.job.completed".into(),
        job_id: "job_retry_1".into(),
        organization_id: "org_1".into(),
        target_table: "shipments".into(),
        status: JobStatus::Completed,
        timestamps: app::support::ingest::JobTimestamps {
            received_at: "2026-12-03T00:00:00.000Z".into(),
            started_at: "2026-12-03T00:00:01.000Z".into(),
            finished_at: "2026-12-03T00:00:02.000Z".into(),
            total_elapsed_ms: 1000,
        },
        metrics: app::support::ingest::JobMetrics {
            total_rows_read: 10,
            valid_rows_inserted: 10,
            invalid_rows_skipped: 0,
            rows_per_second: 10.0,
        },
        artifacts: Default::default(),
    };

    dispatcher.dispatch(&config, &payload).await.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert!(body.lock().await.as_deref().unwrap_or("").contains("job_retry_1"));
}

#[tokio::test]
async fn prometheus_metrics_server_exposes_all_prd_metrics() {
    let handle = init_prometheus_recorder().unwrap();
    record_job_completed(true);
    record_rows_processed("logistics_shipment_logs", 5000);
    record_batch_duration(Duration::from_millis(42));
    record_memory_allocated_bytes();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let addr = spawn_metrics_server(0, handle, shutdown_rx).await.unwrap();

    let body = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();

    let _ = shutdown_tx.send(true);

    assert!(body.contains("ironingest_jobs_total"));
    assert!(body.contains("ironingest_rows_processed_total"));
    assert!(body.contains("ironingest_batch_processing_duration_seconds"));
    assert!(body.contains("ironingest_memory_allocated_bytes"));
}

#[tokio::test]
async fn process_job_executes_end_to_end_with_error_report_and_webhook() {
    let mut csv_file = NamedTempFile::with_suffix(".csv").unwrap();
    writeln!(csv_file, "No Resi,Berat KG,Tanggal").unwrap();
    for idx in 1..=8 {
        writeln!(csv_file, "RESI-{idx:03},{idx}.5,2026-12-03").unwrap();
    }
    writeln!(csv_file, "RESI-BAD1,NaN,2026-12-03").unwrap();
    writeln!(csv_file, "RESI-BAD2,2.5,2026-02-30").unwrap();

    let report_dir = tempdir().unwrap();
    let (webhook_url, attempts, body) = spawn_mock_webhook_server(0).await;

    let job = IngestionJob {
        job_id: "01JED_E2E_001".into(),
        organization_id: "org_test".into(),
        source: JobSource {
            storage_type: StorageType::File,
            endpoint: None,
            bucket: None,
            key: csv_file.path().display().to_string(),
            region: None,
        },
        file_spec: FileSpec {
            format: FileFormat::Csv,
            delimiter: ",".into(),
            has_header: true,
            sheet_name: None,
        },
        destination: JobDestination {
            table_name: "logistics_shipment_logs".into(),
            conflict_resolution: ConflictResolution::Insert,
            conflict_columns: Vec::new(),
            column_mapping: BTreeMap::from([
                ("No Resi".into(), "tracking_number".into()),
                ("Berat KG".into(), "weight_kg".into()),
                ("Tanggal".into(), "shipment_date".into()),
            ]),
        },
        execution_policy: ExecutionPolicy {
            batch_size: 4,
            strict_mode: false,
            max_error_threshold_percent: 25.0,
        },
        notification: Some(NotificationConfig {
            webhook_url,
            secret_token: Some("whsec_e2e".into()),
        }),
    };

    let mut deps = JobDependencies {
        storage: StorageFetcher::new(64 * 1024, None, false),
        sink: InMemorySink::new(sample_schema()),
        progress: ProgressTracker::noop(),
        uploader: ErrorReportUploader::from_config(&app::config::ingest::Ingest {
            metrics_port: 9100,
            redis_stream_key: "ingest:jobs".into(),
            redis_consumer_group: "iron_workers".into(),
            redis_consumer_name: "test".into(),
            redis_block_ms: 2000,
            redis_claim_idle_ms: 60000,
            default_chunk_size: 5000,
            max_concurrent_jobs: 2,
            io_buffer_bytes: 64 * 1024,
            aws_endpoint_url: None,
            aws_s3_force_path_style: false,
        })
        .with_local_dir(report_dir.path().to_path_buf()),
        webhook: WebhookDispatcher::new().with_retry_policy(2, Duration::from_millis(5)),
    };

    let outcome = process_job(&job, Utc::now(), &mut deps).await.unwrap();

    assert_eq!(outcome.status, JobStatus::CompletedWithWarnings);
    assert_eq!(outcome.metrics.total_rows_read, 10);
    assert_eq!(outcome.metrics.valid_rows_inserted, 8);
    assert_eq!(outcome.metrics.invalid_rows_skipped, 2);
    assert!(outcome.artifacts.error_report_url.is_some());
    assert!(outcome.artifacts.checksum_sha256.is_some());

    let report_path = report_dir.path().join("errors_01JED_E2E_001.csv");
    let report_text = std::fs::read_to_string(&report_path).unwrap();
    assert!(report_text.contains("RESI-BAD1") || report_text.contains("NaN"));
    assert!(report_text.contains("2026-02-30"));

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(
        body.lock()
            .await
            .as_deref()
            .unwrap_or("")
            .contains("COMPLETED_WITH_WARNINGS")
    );
}

#[tokio::test]
async fn process_job_aborts_when_error_threshold_exceeded() {
    let mut csv_file = NamedTempFile::with_suffix(".csv").unwrap();
    writeln!(csv_file, "No Resi,Berat KG,Tanggal").unwrap();
    writeln!(csv_file, "RESI-1,1.0,2026-12-03").unwrap();
    writeln!(csv_file, "RESI-2,NaN,2026-12-03").unwrap();

    let job = IngestionJob {
        job_id: "01JED_THRESH_001".into(),
        organization_id: "org_test".into(),
        source: JobSource {
            storage_type: StorageType::File,
            endpoint: None,
            bucket: None,
            key: csv_file.path().display().to_string(),
            region: None,
        },
        file_spec: FileSpec {
            format: FileFormat::Csv,
            delimiter: ",".into(),
            has_header: true,
            sheet_name: None,
        },
        destination: JobDestination {
            table_name: "logistics_shipment_logs".into(),
            conflict_resolution: ConflictResolution::Insert,
            conflict_columns: Vec::new(),
            column_mapping: BTreeMap::from([
                ("No Resi".into(), "tracking_number".into()),
                ("Berat KG".into(), "weight_kg".into()),
                ("Tanggal".into(), "shipment_date".into()),
            ]),
        },
        execution_policy: ExecutionPolicy {
            batch_size: 10,
            strict_mode: false,
            max_error_threshold_percent: 10.0,
        },
        notification: None,
    };

    let mut deps = JobDependencies {
        storage: StorageFetcher::new(64 * 1024, None, false),
        sink: InMemorySink::new(sample_schema()),
        progress: ProgressTracker::noop(),
        uploader: ErrorReportUploader::from_config(&app::config::ingest::Ingest {
            metrics_port: 9100,
            redis_stream_key: "ingest:jobs".into(),
            redis_consumer_group: "iron_workers".into(),
            redis_consumer_name: "test".into(),
            redis_block_ms: 2000,
            redis_claim_idle_ms: 60000,
            default_chunk_size: 5000,
            max_concurrent_jobs: 2,
            io_buffer_bytes: 64 * 1024,
            aws_endpoint_url: None,
            aws_s3_force_path_style: false,
        }),
        webhook: WebhookDispatcher::new(),
    };

    let err = process_job(&job, Utc::now(), &mut deps).await.unwrap_err();
    assert!(matches!(err, IngestError::ThresholdExceeded { .. }));
    assert!(err.is_policy_violation());
}
