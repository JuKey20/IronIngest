# Task List: IronIngest Engine

> **Rule:** Every completed task or code update MUST be recorded in [`CHANGELOG.md`](../CHANGELOG.md) and checked off here. Always load the required skills before implementing each task.

## Phase 1: Foundation, Config & Domain Contracts
- [x] **Task 1:** Project dependencies (`Cargo.toml`), typed config (`src/config/ingest.rs`), `.env.example`, and `CHANGELOG.md` setup *(Skills: `writing-laravel-rust-apps`)*
- [x] **Task 2:** Domain contracts, Redis payload, webhook payload, error report schema, and `IngestError` enum (`src/support/ingest/`) *(Skills: `writing-laravel-rust-apps`, `testing-laravel-rust-apps`)*
- [x] **Checkpoint 1:** `cargo check`, `cargo clippy --all-targets`, unit tests pass, `CHANGELOG.md` updated

## Phase 2: Streaming File Ingestion & Modular Parsers (FR-02, FR-03)
- [x] **Task 3:** Multi-source streaming storage reader (`file://`, `s3://`, `minio://`) with bounded 8 MB buffer (`src/services/ingest/storage.rs`) *(Skills: `writing-laravel-rust-apps`, `testing-laravel-rust-apps`)*
- [x] **Task 4:** Streaming CSV parser & chunk producer (`src/services/ingest/csv_stream.rs`) *(Skills: `writing-laravel-rust-apps`, `testing-laravel-rust-apps`)*
- [x] **Task 5:** Streaming XLSX parser via `calamine` (`src/services/ingest/xlsx_stream.rs`) *(Skills: `writing-laravel-rust-apps`, `testing-laravel-rust-apps`)*
- [x] **Checkpoint 2:** CSV & XLSX streaming unit tests pass, `cargo clippy` clean, `CHANGELOG.md` updated

## Phase 3: Parallel Validation, Sanitization & Error Collector (FR-04)
- [x] **Task 6:** Rayon parallel batch validator, sanitizer, column mapper, strict/threshold policy, and CSV error collector (`src/services/ingest/validator.rs`, `error_collector.rs`) *(Skills: `writing-laravel-rust-apps`, `validation-and-input`, `security-and-hardening`, `testing-laravel-rust-apps`)*
- [x] **Checkpoint 3:** Validator & error collector tests pass, `cargo clippy` clean, `CHANGELOG.md` updated

## Phase 4: High-Throughput PostgreSQL Sink (FR-05)
- [x] **Task 7:** SQL identifier allow-list guard, `information_schema` type introspection & Binary `COPY FROM STDIN` sink (`src/services/ingest/postgres_copy.rs`, `sink.rs`) *(Skills: `writing-laravel-rust-apps`, `database-and-models`, `security-and-hardening`)*
- [x] **Task 8:** Parameterized `UNNEST` bulk upsert sink & per-chunk row-level failure fallback (`src/services/ingest/postgres_upsert.rs`, `sink.rs`) *(Skills: `writing-laravel-rust-apps`, `database-and-models`, `testing-laravel-rust-apps`)*
- [x] **Checkpoint 4:** COPY & UPSERT sink tests pass, SQL injection guard verified, `CHANGELOG.md` updated

## Phase 5: Telemetry, Notifications & End-to-End Job Action (FR-06, NFR-6.2)
- [x] **Task 9:** Redis progress tracker (`HSET ingest:progress:{job_id}`), S3 error report uploader (SHA-256), and Webhook dispatcher with 3x retry (`src/services/ingest/notifier.rs`) *(Skills: `writing-laravel-rust-apps`, `testing-laravel-rust-apps`)*
- [x] **Task 10:** Structured JSON tracing (`job_id`, `organization_id` spans) & Prometheus metrics exporter `:9100/metrics` (`src/services/ingest/metrics.rs`) *(Skills: `writing-laravel-rust-apps`, `observability-and-instrumentation`)*
- [x] **Task 11:** End-to-end single-job orchestrator action (`src/actions/ingest/process_job.rs`) *(Skills: `writing-laravel-rust-apps`, `testing-laravel-rust-apps`)*
- [x] **Checkpoint 5:** End-to-end single-job pipeline tests pass, `cargo clippy` clean, `CHANGELOG.md` updated

## Phase 6: Redis Streams Daemon Worker & Crash Recovery (FR-01)
- [x] **Task 12:** Redis Streams consumer (`XGROUP CREATE MKSTREAM`, `XREADGROUP`, `XAUTOCLAIM`, `XACK`, exponential backoff, DLQ) (`src/services/ingest/consumer.rs`) *(Skills: `writing-laravel-rust-apps`, `queues-and-workflows`, `testing-laravel-rust-apps`)*
- [x] **Task 13:** `ingest:work` console daemon command with `MAX_CONCURRENT_JOBS` concurrency & `SIGINT`/`SIGTERM` graceful shutdown (`src/console/ingest_worker.rs`) *(Skills: `writing-laravel-rust-apps`, `queues-and-workflows`)*
- [x] **Checkpoint 6:** Worker daemon boots, processes jobs, recovers crashed PEL jobs, shuts down cleanly, `CHANGELOG.md` updated

## Phase 7: Integration Tests, Benchmarks & Containerization
- [x] **Task 14:** Integration tests: 100k-row CSV pipeline + crash/`XAUTOCLAIM` recovery (`tests/integration_csv_test.rs`, `tests/integration_recovery_test.rs`) *(Skills: `testing-laravel-rust-apps`)*
- [x] **Task 15:** Criterion 1M-row CSV parser benchmark (`benches/parser_benchmark.rs`) & multi-stage `Dockerfile` *(Skills: `performance-optimization`, `ci-cd-and-automation`)*
- [x] **Checkpoint 7 (Engine Ready):** All engine tests, lints, formatting, and benchmarks verified; `CHANGELOG.md` updated

## Phase 8: Web UI Dashboard & Control Plane (Inertia + React + TypeScript)
- [ ] **Task 16:** `ingestion_jobs` migration, model/factory/policy (`src/models/ingestion_job.rs`), and upload/submit resource handlers (`src/http/handlers/ingestion_jobs.rs`) *(Skills: `writing-laravel-rust-apps`, `database-and-models`, `validation-and-input`, `auth-and-authorization`, `testing-laravel-rust-apps`)*
- [ ] **Task 17:** Live progress endpoint (`src/http/handlers/ingestion_job_progress.rs`) and error report download handler (`src/http/handlers/ingestion_job_error_reports.rs`) *(Skills: `writing-laravel-rust-apps`, `auth-and-authorization`, `testing-laravel-rust-apps`)*
- [ ] **Task 18:** Inertia React Dashboard pages (`resources/js/pages/Ingest/Index.tsx`, `Create.tsx`, `Show.tsx`) for upload, live progress, and error report download *(Skills: `inertia-frontend`, `frontend-ui-engineering`, `modern-web-guidance`)*
- [ ] **Checkpoint 8 (Full-Stack Complete):** Backend + frontend checks pass, end-to-end UI flow verified, `CHANGELOG.md` finalized
