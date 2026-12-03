mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use app::actions::ingest::{ChunkSink, JobDependencies, process_job};
use app::config::ingest::Ingest;
use app::services::ingest::{
    ColumnSpec, ErrorReportUploader, PostgresSink, ProgressTracker, SinkWriteResult, StorageFetcher, ValidatedChunk,
    WebhookDispatcher, sample_process_rss_bytes,
};
use app::support::ingest::{ConflictResolution, JobDestination, JobStatus, Result};
use chrono::Utc;
use sqlx::postgres::PgPoolOptions;
use tempfile::tempdir;

struct CountingSink {
    schema: HashMap<String, ColumnSpec>,
    written: Arc<AtomicU64>,
}

impl ChunkSink for CountingSink {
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
        self.written.fetch_add(count, Ordering::Relaxed);
        Ok(SinkWriteResult {
            rows_written: count,
            failed_rows: Vec::new(),
        })
    }
}

#[tokio::test]
async fn processes_100k_csv_rows_end_to_end_within_memory_budget() {
    let (fixture, expected_valid, expected_invalid) = common::generate_csv_fixture(100_000, 200);
    assert_eq!(expected_valid, 99_500);
    assert_eq!(expected_invalid, 500);

    let report_dir = tempdir().unwrap();
    let job = common::build_local_csv_job(
        "01JED_INT_100K",
        fixture.path(),
        "logistics_shipment_logs",
        ConflictResolution::Insert,
    );

    let written = Arc::new(AtomicU64::new(0));
    let app = app::testing::configure().create();
    let ingest_config = app.config().section::<Ingest>();

    let mut deps = JobDependencies {
        storage: StorageFetcher::from_config(ingest_config),
        sink: CountingSink {
            schema: common::shipment_schema(),
            written: Arc::clone(&written),
        },
        progress: ProgressTracker::noop(),
        uploader: ErrorReportUploader::from_config(ingest_config).with_local_dir(report_dir.path().to_path_buf()),
        webhook: WebhookDispatcher::new(),
    };

    let outcome = process_job(&job, Utc::now(), &mut deps).await.unwrap();

    assert_eq!(outcome.status, JobStatus::CompletedWithWarnings);
    assert_eq!(outcome.metrics.total_rows_read, 100_000);
    assert_eq!(outcome.metrics.valid_rows_inserted, 99_500);
    assert_eq!(outcome.metrics.invalid_rows_skipped, 500);
    assert_eq!(written.load(Ordering::Relaxed), 99_500);

    let report_path = report_dir.path().join("errors_01JED_INT_100K.csv");
    let report_lines = std::fs::read_to_string(&report_path).unwrap().lines().count();
    assert_eq!(report_lines, 501); // 1 header + 500 error rows.

    let rss_bytes = sample_process_rss_bytes();
    if rss_bytes > 0 {
        assert!(
            rss_bytes < 128 * 1024 * 1024,
            "RSS exceeded generous debug-test ceiling: {} bytes",
            rss_bytes
        );
    }
}

#[tokio::test]
#[ignore = "requires live DATABASE_URL PostgreSQL instance"]
async fn processes_100k_csv_rows_into_live_postgres() {
    let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await
        .unwrap();

    let table_name = "ironingest_integration_shipments";
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table_name}")))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE {table_name} (
            tracking_number TEXT PRIMARY KEY,
            shipment_date DATE NOT NULL,
            weight_kg DOUBLE PRECISION NOT NULL,
            status TEXT NOT NULL
        )"
    )))
    .execute(&pool)
    .await
    .unwrap();

    let (fixture, expected_valid, expected_invalid) = common::generate_csv_fixture(100_000, 200);
    let report_dir = tempdir().unwrap();
    let job = common::build_local_csv_job("01JED_PG_100K", fixture.path(), table_name, ConflictResolution::Insert);

    let app = app::testing::configure().create();
    let ingest_config = app.config().section::<Ingest>();

    let mut deps = JobDependencies {
        storage: StorageFetcher::from_config(ingest_config),
        sink: PostgresSink::new(pool.clone()),
        progress: ProgressTracker::noop(),
        uploader: ErrorReportUploader::from_config(ingest_config).with_local_dir(report_dir.path().to_path_buf()),
        webhook: WebhookDispatcher::new(),
    };

    let outcome = process_job(&job, Utc::now(), &mut deps).await.unwrap();
    assert_eq!(outcome.metrics.valid_rows_inserted, expected_valid);
    assert_eq!(outcome.metrics.invalid_rows_skipped, expected_invalid);

    let count: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table_name}")))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count.0 as u64, expected_valid);

    sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table_name}")))
        .execute(&pool)
        .await
        .unwrap();
}
