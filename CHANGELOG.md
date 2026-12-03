# Changelog

All notable changes, features, fixes, and architectural updates to **IronIngest** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Fixed
- **Live Progress Completion & DB Sync (`notifier.rs`, `process_job.rs`, `ingestion_job_progress.rs`, `ingest_worker.rs`):** Added `ProgressTracker::record_completion` so completed jobs write terminal status (`COMPLETED` / `COMPLETED_WITH_WARNINGS`), valid/skipped row counts, and `error_report_available` to Redis `ingest:progress:{job_id}` (stopping frontend polling immediately on completion), and added `sync_job_record` in `ingest:work` to persist final status, metrics, `error_report_path`, and `checksum_sha256` back to PostgreSQL `ingest_jobs`.
- **Route Model Binding (`src/routes/web.rs`):** Renamed route parameters from `{job}` to `{ingest_job}` on `/ingest/{ingest_job}`, `/ingest/{ingest_job}/progress`, and `/ingest/{ingest_job}/error-report` to match Laravel for Rust's automatic snake_case binding for `IngestJob`.

### Added
- **Phase 8 — Saved Ingestion Templates:**
  - Added forward-only migration `database/migrations/2026_12_03_000002_create_ingest_templates_table.rs` and `IngestTemplate` model + `IngestTemplatePolicy` + `IngestTemplateFactory` in `src/models/ingest_template.rs`.
  - Added `src/http/handlers/ingest_templates.rs` (`store`, `destroy`) and wired `POST /ingest/templates` & `DELETE /ingest/templates/{ingest_template}` in `src/routes/web.rs`.
  - Updated `ingestion_jobs::create` and `resources/js/pages/Ingest/Create.tsx` with a **Saved Templates** bar allowing one-click loading, saving, and deleting reusable table/mapping configurations without manual re-entry.
- **Phase 8 — Interactive Step-by-Step Upload Tutorial:**
  - Added reusable `IngestGuide` component in `resources/js/components/IngestGuide.tsx` explaining all 5 steps (custom PostgreSQL target table with auto schema introspection, custom CSV/XLSX headers & data types, `column_mapping` JSON, INSERT/UPSERT & error threshold policies, and live worker monitoring), complete with a copyable sample `CREATE TABLE` SQL snippet, one-click client-side `sample_shipments.csv` download, and form preset auto-fill.
  - Integrated `IngestGuide` into `resources/js/pages/Ingest/Create.tsx` (expanded by default with preset auto-fill button) and `resources/js/pages/Ingest/Index.tsx` (auto-expanded when no jobs exist).
- **Phase 8 — Task 16, Task 17 & Task 18 (Web UI Dashboard & Control Plane — Full-Stack Complete):**
  - Added forward-only migration `database/migrations/2026_12_03_000001_create_ingest_jobs_table.rs` and `IngestJob` model + `IngestJobPolicy` (`#[policy]`) + `IngestJobFactory` (`#[factory]`) in `src/models/ingest_job.rs`.
  - Added resource-oriented upload/dashboard handlers in `src/http/handlers/ingestion_jobs.rs` (`index`, `create`, `store`, `show`) with `#[laravel::input]` + `UploadedFile` validation (`.csv`/`.xlsx`), SQL identifier guard, and Redis Stream `XADD` enqueueing.
  - Added thin sub-resource handlers in `src/http/handlers/ingestion_job_progress.rs` (live Redis `HGETALL ingest:progress:{job_id}` JSON polling) and `src/http/handlers/ingestion_job_error_reports.rs` (authorized `File::download` for `errors_{job_id}.csv`), wired in `src/routes/web.rs`.
  - Built Inertia v3 + React + TypeScript + Tailwind v4 dashboard pages: `resources/js/pages/Ingest/Index.tsx`, `Create.tsx`, and `Show.tsx` (upload form, live progress bar polling, and one-click error report download).
  - Verified full-stack: **37/37 Rust tests passing**, `cargo clippy --all-targets -- -D warnings` & `cargo fmt --check` clean, `cargo run -- route:list` shows all 6 `/ingest` routes, `npm run types:check` (`tsc --noEmit`), `npm run check` (`vp check`), and `npm run build` (`vp build` in 3.11s) all clean.
- **Phase 7 — Task 14 & Task 15 (Integration Tests, Criterion Benchmark & Production Dockerfile — Engine Complete):**
  - Added shared 100k-row CSV fixture builder in `tests/common/mod.rs`.
  - Added `tests/integration_csv_test.rs` verifying 100,000-row CSV ingestion (99,500 valid + 500 invalid rows + verified 501-line `errors_{job_id}.csv` + RSS budget check) plus an opt-in live PostgreSQL 100k-row test.
  - Added `tests/integration_recovery_test.rs` covering crash/DLQ disposition and an opt-in live Redis `XAUTOCLAIM` stale PEL recovery test.
  - Added `benches/parser_benchmark.rs` (`criterion 0.5`) benchmarking 1,000,000 CSV records at 5,000-row chunks and multi-stage non-root Distroless `Dockerfile` exposing `:9100` with `CMD ["ingest:work"]`.
  - Verified **37/37 tests passing** (plus 2 live-service tests cleanly gated), benchmark compiles cleanly (`cargo test --benches --no-run`), `cargo clippy --all-targets -- -D warnings` & `cargo fmt --check` clean.
- **Phase 6 — Task 12 & Task 13 (Redis Streams Daemon Worker & Crash Recovery):**
  - Added `RedisStreamConsumer`, `ConsumerConfig`, `ExponentialBackoff` (1s–30s cap), and `decide_disposition` in `src/services/ingest/consumer.rs` supporting `XGROUP CREATE MKSTREAM`, `XREADGROUP` (`COUNT` + `BLOCK`), `XAUTOCLAIM` stale PEL recovery, `XACK`, `enqueue_job` (`XADD`), and DLQ routing (`{stream}:dlq`).
  - Added `#[command("ingest:work")]` console daemon in `src/console/ingest_worker.rs` (registered in `src/console/mod.rs`) with `Semaphore`-bounded concurrency (`MAX_CONCURRENT_JOBS`), Prometheus metrics server boot, periodic `XAUTOCLAIM` sweep, and graceful `SIGINT`/`SIGTERM` draining.
  - Added `tests/ingest_consumer.rs` (3/3 passing) and verified `cargo run -- list` discovers `ingest:work`; total 35/35 tests pass with `clippy --all-targets -D warnings` & `rustfmt` clean.
- **Phase 5 — Task 9, Task 10 & Task 11 (Telemetry, Notifications & End-to-End Pipeline):**
  - Added `ProgressTracker` (`HSET ingest:progress:{job_id}` with throttling + failure recording), `ErrorReportUploader` (S3/MinIO & local `errors_{job_id}.csv` upload with SHA-256 artifact), and `WebhookDispatcher` (`reqwest` rustls with up to 3x exponential-backoff retries and secret-free structured logs) in `src/services/ingest/notifier.rs`.
  - Added Prometheus metrics instrumentation (`ironingest_jobs_total`, `ironingest_rows_processed_total`, `ironingest_batch_processing_duration_seconds`, `ironingest_memory_allocated_bytes` via `/proc/self/statm` RSS sampling) and lightweight `/metrics` HTTP server in `src/services/ingest/metrics.rs`.
  - Added end-to-end single-job orchestrator action `actions::ingest::process_job` + `ChunkSink` trait in `src/actions/ingest/process_job.rs` tying together Steps A–G under `tracing::info_span!("ingest_job", job_id, organization_id)`.
  - Added `tests/ingest_pipeline.rs` (4/4 passing covering 3x webhook retry, live `/metrics` scrape, full CSV pipeline with error report + webhook, and threshold abort); total 32/32 tests pass with `clippy --all-targets -D warnings` & `rustfmt` clean.
- **Phase 4 — Task 7 & Task 8 (High-Throughput PostgreSQL Sink):**
  - Added SQL identifier allow-list guard (`validate_sql_identifier`, `quote_identifier`), PostgreSQL `information_schema.columns` auto-introspector (`introspect_table_schema`, `map_pg_udt_to_column_type`), SQLx error classifier, and `PostgresSink` orchestrator in `src/services/ingest/sink.rs`.
  - Added PostgreSQL Binary `COPY FROM STDIN (FORMAT BINARY)` streaming writer (`copy_chunk`, `build_copy_sql`, `PGCOPY` wire encoder) in `src/services/ingest/postgres_copy.rs` flushing in 256 KB slices inside per-chunk transactions.
  - Added parameterized bulk `UNNEST` Upsert / Skip writer (`upsert_chunk`, `build_unnest_upsert_sql`, `ON CONFLICT ... DO UPDATE SET` / `DO NOTHING`) and row-by-row chunk fallback isolator (`write_chunk_row_by_row`) in `src/services/ingest/postgres_upsert.rs` using `sqlx::AssertSqlSafe` after strict identifier validation.
  - Added `tests/ingest_sink.rs` (5/5 passing); total 28/28 tests pass with `clippy --all-targets -D warnings` & `rustfmt` clean.
- **Phase 3 — Task 6 (Rayon Parallel Validator & Streaming Error Collector):**
  - Added `ErrorCollector` and `ErrorReportArtifact` in `src/services/ingest/error_collector.rs` streaming invalid rows directly to a lazily-created temp CSV (`row_number,failed_field,raw_value,error_reason`) while computing a live SHA-256 digest with bounded memory.
  - Added `validate_chunk`, `validate_chunk_async`, `sanitize_field`, `check_error_threshold`, `ColumnSpec`, `ColumnType`, and `TypedValue` in `src/services/ingest/validator.rs` using `rayon` inside `spawn_blocking` for parallel validation of Integer, Float (rejecting `NaN`/`inf`), String, Boolean, Date (`YYYY-MM-DD`), and Datetime (ISO-8601), plus null-byte/whitespace sanitization, `strict_mode`, and `max_error_threshold_percent` enforcement.
  - Added `tests/ingest_validator.rs` (6/6 passing); total 23/23 tests pass with `clippy --all-targets -D warnings` & `rustfmt` clean.
- **Phase 2 — Task 3 (Multi-Source Streaming Fetcher):** Added `StorageFetcher` and `parse_storage_uri` in `src/services/ingest/storage.rs` supporting `file://`, `s3://`, and `minio://` via `aws-sdk-s3` `ByteStream::into_async_read()` with bounded configurable I/O buffer (default 8 MB) and bounded temp-file spooling (`SeekableInput`) for seekable formats like XLSX; added `tests/ingest_storage.rs`.
- **Phase 2 — Task 4 (Streaming CSV Parser):** Added `parse_csv_chunks` and `spawn_csv_chunk_stream` in `src/services/ingest/csv_stream.rs` using `csv` + `tokio_util::io::SyncIoBridge` inside `spawn_blocking` with custom delimiter (`,`, `;`, `|`, `\t`), quoted fields, header auto-detection, blank-row skipping, 1-based row tracking, and bounded `mpsc` chunk streaming (`RawChunk`); added `tests/ingest_csv_stream.rs`.
- **Phase 2 — Task 5 (Streaming XLSX Parser):** Added `parse_xlsx_chunks` and `spawn_xlsx_chunk_stream` in `src/services/ingest/xlsx_stream.rs` using `calamine 0.39` `worksheet_cells_reader` for true row-by-row XML streaming without loading entire sheets into RAM, supporting active/named sheet selection and unified `RawChunk` emission; added `tests/ingest_xlsx_stream.rs` with `rust_xlsxwriter` fixtures.
- **Phase 2 — Verification:** All 17 unit/stream tests pass (`ingest_foundation`, `ingest_storage`, `ingest_csv_stream`, `ingest_xlsx_stream`), `cargo clippy --all-targets -- -D warnings` & `cargo fmt --check` clean.
- **Phase 1 — Task 1 (Typed Configuration):** Added `Ingest` configuration section (`#[derive(Section)]`) in `src/config/ingest.rs` exposing all PRD Section 10 environment variables (`HTTP_METRICS_PORT`, `REDIS_STREAM_KEY`, `REDIS_CONSUMER_GROUP`, `REDIS_CONSUMER_NAME`, `REDIS_BLOCK_MS`, `REDIS_CLAIM_IDLE_MS`, `DEFAULT_CHUNK_SIZE`, `MAX_CONCURRENT_JOBS`, `INGEST_IO_BUFFER_BYTES`, `AWS_ENDPOINT_URL`, `AWS_S3_FORCE_PATH_STYLE`) and documented them in `.env.example`.
- **Phase 1 — Task 2 (Domain Contracts & Error Hierarchy):** Added strongly-typed IronIngest contracts under `src/support/ingest/` (`IngestionJob`, `JobSource`, `FileSpec`, `JobDestination`, `ExecutionPolicy`, `NotificationConfig`, `ErrorReportRow`, `JobStatus`, `WebhookPayload`, `ProgressSnapshot`) and unified `thiserror`-based `IngestError` with PRD severity classification (`TransientInfrastructure`, `FatalIngestion`, `NonFatalRowData`, `PolicyViolation`).
- **Phase 1 — Verification:** Added `tests/ingest_foundation.rs` covering PRD default config, environment overrides, PRD Section 5.1 payload parsing/validation, Section 5.3 webhook serialization, and error severity classification (6/6 passing, `clippy --all-targets -D warnings` & `rustfmt` clean).
- **Plan Update:** Added **Phase 8 (Web UI Dashboard & Control Plane — Inertia/React)** covering file upload, real-time progress tracking, and error report download to `tasks/plan.md` and `tasks/todo.md`.

### Planned / Initialized
- Created structured implementation plan in `tasks/plan.md` aligning the IronIngest Engine PRD (`v1.0.0-PROD`) with the existing **Laravel for Rust** (`laravel-rust`) project architecture and installed skills.
- Created live task checklist in `tasks/todo.md` broken into 7 phases, 15 verifiable tasks, and 7 checkpoints.
- Established mandatory change-tracking policy: every completed task, feature, or update must be recorded in this changelog and checked off in `tasks/todo.md`.
