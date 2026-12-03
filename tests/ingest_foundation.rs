use app::config::ingest::Ingest;
use app::support::ingest::{
    ConflictResolution, ErrorCategory, FileFormat, IngestError, IngestionJob, JobArtifacts, JobMetrics, JobStatus,
    JobTimestamps, StorageType, WebhookPayload,
};

#[test]
fn ingest_config_loads_prd_defaults() {
    let app = app::testing::configure().create();
    let config = app.config().section::<Ingest>();

    assert_eq!(config.metrics_port, 9100);
    assert_eq!(config.redis_stream_key, "ingest:jobs");
    assert_eq!(config.redis_consumer_group, "iron_workers");
    assert_eq!(config.redis_block_ms, 2000);
    assert_eq!(config.redis_claim_idle_ms, 60000);
    assert_eq!(config.default_chunk_size, 5000);
    assert_eq!(config.max_concurrent_jobs, 2);
    assert_eq!(config.io_buffer_bytes, 8_388_608);
    assert!(!config.aws_s3_force_path_style);
}

#[test]
fn ingest_config_respects_environment_overrides() {
    let app = app::testing::configure()
        .with_env("HTTP_METRICS_PORT", "9200")
        .with_env("REDIS_STREAM_KEY", "custom:jobs")
        .with_env("DEFAULT_CHUNK_SIZE", "2500")
        .with_env("MAX_CONCURRENT_JOBS", "4")
        .with_env("AWS_S3_FORCE_PATH_STYLE", "true")
        .create();
    let config = app.config().section::<Ingest>();

    assert_eq!(config.metrics_port, 9200);
    assert_eq!(config.redis_stream_key, "custom:jobs");
    assert_eq!(config.default_chunk_size, 2500);
    assert_eq!(config.max_concurrent_jobs, 4);
    assert!(config.aws_s3_force_path_style);
}

#[test]
fn ingestion_job_deserializes_prd_section_5_1_contract() {
    let raw = r#"{
        "job_id": "01JED234ABCD5678EFGH901234",
        "organization_id": "org_enterprise_99",
        "source": {
            "storage_type": "s3",
            "endpoint": "s3.ap-southeast-1.amazonaws.com",
            "bucket": "company-data-lake",
            "key": "incoming/2026/12/master_shipments_500k.csv",
            "region": "ap-southeast-1"
        },
        "file_spec": {
            "format": "CSV",
            "delimiter": ",",
            "has_header": true,
            "sheet_name": null
        },
        "destination": {
            "table_name": "logistics_shipment_logs",
            "conflict_resolution": "UPSERT",
            "conflict_columns": ["tracking_number", "organization_id"],
            "column_mapping": {
                "No Resi": "tracking_number",
                "Tanggal": "shipment_date",
                "Berat KG": "weight_kg",
                "Status": "status",
                "Penerima": "recipient_name"
            }
        },
        "execution_policy": {
            "batch_size": 5000,
            "strict_mode": false,
            "max_error_threshold_percent": 10.0
        },
        "notification": {
            "webhook_url": "https://api.internal.corp/v1/ingest/callbacks",
            "secret_token": "whsec_live_99x8a7b6c5d4"
        }
    }"#;

    let job = IngestionJob::from_json(raw).expect("valid PRD payload should parse");

    assert_eq!(job.job_id, "01JED234ABCD5678EFGH901234");
    assert_eq!(job.source.storage_type, StorageType::S3);
    assert_eq!(
        job.source.uri(),
        "s3://company-data-lake/incoming/2026/12/master_shipments_500k.csv"
    );
    assert_eq!(job.file_spec.format, FileFormat::Csv);
    assert_eq!(job.file_spec.delimiter_byte().unwrap(), b',');
    assert_eq!(job.destination.conflict_resolution, ConflictResolution::Upsert);
    assert_eq!(job.destination.column_mapping.len(), 5);
    assert_eq!(job.execution_policy.batch_size, 5000);
    assert!(!job.execution_policy.strict_mode);
}

#[test]
fn ingestion_job_rejects_upsert_without_conflict_columns() {
    let raw = r#"{
        "job_id": "job_1",
        "organization_id": "org_1",
        "source": {
            "storage_type": "file",
            "endpoint": null,
            "bucket": null,
            "key": "/tmp/test.csv",
            "region": null
        },
        "file_spec": {
            "format": "CSV",
            "delimiter": ",",
            "has_header": true,
            "sheet_name": null
        },
        "destination": {
            "table_name": "shipments",
            "conflict_resolution": "UPSERT",
            "conflict_columns": [],
            "column_mapping": { "Code": "code" }
        },
        "notification": null
    }"#;

    let err = IngestionJob::from_json(raw).unwrap_err();

    assert!(err.is_fatal());
    assert!(err.to_string().contains("conflict_columns"));
}

#[test]
fn webhook_payload_serializes_prd_section_5_3_contract() {
    let payload = WebhookPayload {
        event: "ingest.job.completed".into(),
        job_id: "01JED234ABCD5678EFGH901234".into(),
        organization_id: "org_enterprise_99".into(),
        target_table: "logistics_shipment_logs".into(),
        status: JobStatus::CompletedWithWarnings,
        timestamps: JobTimestamps {
            received_at: "2026-12-02T13:30:00.102Z".into(),
            started_at: "2026-12-02T13:30:01.005Z".into(),
            finished_at: "2026-12-02T13:30:15.820Z".into(),
            total_elapsed_ms: 14815,
        },
        metrics: JobMetrics {
            total_rows_read: 500_000,
            valid_rows_inserted: 498_500,
            invalid_rows_skipped: 1_500,
            rows_per_second: 33749.5,
        },
        artifacts: JobArtifacts {
            error_report_url: Some("s3://company-data-lake/reports/2026/errors_01JED234ABCD5678EFGH901234.csv".into()),
            checksum_sha256: Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".into()),
        },
    };

    let value = serde_json::to_value(&payload).expect("webhook payload should serialize");

    assert_eq!(value["status"], "COMPLETED_WITH_WARNINGS");
    assert_eq!(value["metrics"]["total_rows_read"], 500_000);
    assert_eq!(value["timestamps"]["total_elapsed_ms"], 14815);
}

#[test]
fn ingest_errors_classify_by_prd_severity() {
    let transient = IngestError::TransientRedis("connection reset".into());
    let fatal = IngestError::CorruptFile("invalid utf-8".into());
    let policy = IngestError::ThresholdExceeded {
        error_percent: 12.5,
        max_percent: 10.0,
    };
    let row = IngestError::RowValidation {
        row_number: 10,
        field: "weight_kg".into(),
        reason: "NaN".into(),
    };

    assert_eq!(transient.category(), ErrorCategory::TransientInfrastructure);
    assert!(transient.is_transient());

    assert_eq!(fatal.category(), ErrorCategory::FatalIngestion);
    assert!(fatal.is_fatal());

    assert_eq!(policy.category(), ErrorCategory::PolicyViolation);
    assert!(policy.is_policy_violation());

    assert_eq!(row.category(), ErrorCategory::NonFatalRowData);
}
