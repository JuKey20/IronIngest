use std::sync::Arc;

pub mod consumer;
pub mod csv_stream;
pub mod error_collector;
pub mod metrics;
pub mod notifier;
pub mod postgres_copy;
pub mod postgres_upsert;
pub mod sink;
pub mod storage;
pub mod validator;
pub mod xlsx_stream;

pub use consumer::{
    ConsumerConfig, ExponentialBackoff, MessageDisposition, RedisStreamConsumer, StreamMessage, decide_disposition,
};
pub use csv_stream::{parse_csv_chunks, spawn_csv_chunk_stream};
pub use error_collector::{ErrorCollector, ErrorReportArtifact};
pub use metrics::{
    init_prometheus_recorder, record_batch_duration, record_job_completed, record_memory_allocated_bytes,
    record_rows_processed, sample_process_rss_bytes, spawn_metrics_server,
};
pub use notifier::{ErrorReportUploader, ProgressTracker, WebhookDispatcher};
pub use postgres_copy::{
    build_copy_sql, encode_binary_copy_header, encode_binary_copy_row, encode_binary_copy_trailer,
};
pub use postgres_upsert::{build_single_row_sql, build_unnest_upsert_sql};
pub use sink::{
    PostgresSink, SinkWriteResult, introspect_table_schema, map_pg_udt_to_column_type, quote_identifier,
    validate_sql_identifier,
};
pub use storage::{ByteStreamReader, SeekableInput, StorageFetcher, parse_storage_uri};
pub use validator::{
    ColumnSpec, ColumnType, TypedValue, ValidatedChunk, ValidatedRow, check_error_threshold, sanitize_field,
    validate_chunk, validate_chunk_async,
};
pub use xlsx_stream::{parse_xlsx_chunks, spawn_xlsx_chunk_stream};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRow {
    pub row_number: u64,
    pub fields: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawChunk {
    pub headers: Arc<[String]>,
    pub rows: Vec<RawRow>,
}
