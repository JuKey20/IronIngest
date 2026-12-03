# Implementation Plan: IronIngest Engine (Laravel for Rust)

## Overview

IronIngest Engine is a high-throughput, low-memory (< 64 MB RSS) asynchronous data ingestion worker built inside the existing **Laravel for Rust** (`laravel-rust`) application. It consumes ingestion jobs from Redis Streams (`XREADGROUP` / `XAUTOCLAIM`), streams CSV and XLSX files from S3/MinIO or local storage without buffering entire files in memory, validates and sanitizes data in parallel chunks via `rayon`, writes valid batches to PostgreSQL via Binary `COPY` or `UNNEST` bulk upsert, tracks real-time progress in Redis, uploads failed-row CSV reports to object storage, dispatches webhook callbacks with retry, and exposes Prometheus metrics.

Every implementation step adheres strictly to the installed **Laravel for Rust** conventions and relevant project skills, and every completed change is logged in `CHANGELOG.md`.

---

## Architecture Decisions

1. **Laravel for Rust Idiomatic Layout (No Fight Against the Framework)**
   - Keep `[lib] name = "app"` and the Laravel for Rust skeleton (`src/app.rs`, `src/config/`, `src/console/`, `src/services/`, `src/actions/`, `src/support/`, `src/http/handlers/`).
   - Run the IronIngest daemon as a registered console command (`#[command("ingest:work")]` in `src/console/ingest_worker.rs`) so it integrates cleanly with Laravel for Rust config, logging, and container services while still behaving as a standalone containerized worker (`./IronIngest ingest:work`).
2. **Typed Configuration via `laravel::config::Section`**
   - Centralize all IronIngest environment variables (`REDIS_STREAM_KEY`, `REDIS_CONSUMER_GROUP`, `DEFAULT_CHUNK_SIZE`, `MAX_CONCURRENT_JOBS`, `HTTP_METRICS_PORT`, S3/MinIO settings) in `src/config/ingest.rs` rather than scattering `std::env::var` reads.
3. **Strict Async / CPU Separation (Zero Runtime Starvation)**
   - Keep network/file I/O on `tokio` async tasks; offload CSV/XLSX chunk parsing and `rayon` parallel validation via `tokio::task::spawn_blocking` and bounded `tokio::sync::mpsc` channels (backpressure guarantees RSS <= 64 MB).
4. **SQL Injection-Safe Dynamic Targets**
   - Because target table and column names come from job payloads, every SQL identifier (table, columns, conflict columns) MUST be strictly validated against an allow-list regex (`^[a-zA-Z_][a-zA-Z0-9_]*$`, max 63 chars) and verified against PostgreSQL `information_schema.columns` before constructing `COPY` or `UNNEST` queries.
5. **Idiomatic Error Handling**
   - Zero `.unwrap()` / `.expect()` on production paths. Use `thiserror` domain errors (`src/support/ingest/error.rs`) classifying errors into *Transient Infrastructure*, *Fatal Ingestion*, *Non-Fatal Row Data*, and *Policy Violation* (`max_error_threshold_percent`).
6. **Mandatory Change Tracking**
   - Every task completion, feature addition, or update MUST append an entry to `CHANGELOG.md` and update `tasks/todo.md`.

---

## Dependency Graph

```
[Phase 1] Cargo.toml + src/config/ingest.rs + src/support/ingest/* (Contracts & Errors)
     │
     ├──► [Phase 2] Streaming Storage (S3/MinIO/Local) ──► CSV & XLSX Chunk Parsers
     │                                                          │
     ├──► [Phase 3] Rayon Parallel Validator, Sanitizer & Error Collector ◄──┘
     │                                                          │
     ├──► [Phase 4] PostgreSQL Sink (Binary COPY + UNNEST Upsert + Chunk Fallback) ◄──┘
     │                                                          │
     ├──► [Phase 5] Notifier (Redis Progress + S3 Error Upload + Webhook) + Prometheus Metrics
     │                      │                                   │
     │                      └──► End-to-End Job Action (src/actions/ingest/process_job.rs) ◄──┘
     │                                                          │
     ├──► [Phase 6] Redis Streams Consumer (XREADGROUP/XAUTOCLAIM/DLQ) + `ingest:work` Command
     │                                                          │
     └──► [Phase 7] Integration Tests (100k rows + Recovery) + Criterion Benchmark + Dockerfile
```

---

## Mandatory Skill Governance per Phase

Before writing code for any task, load and follow the corresponding installed skills:

| Phase / Area | Required Skills to Load |
|---|---|
| All Rust backend code & layout | `writing-laravel-rust-apps`, `incremental-implementation` |
| Database / PostgreSQL queries & sinks | `database-and-models`, `security-and-hardening` |
| Validation & input sanitization | `validation-and-input`, `security-and-hardening` |
| Background worker / Redis Streams / console | `queues-and-workflows` |
| Logging, tracing spans, Prometheus metrics | `observability-and-instrumentation` |
| Unit, feature, and integration tests | `testing-laravel-rust-apps`, `test-driven-development` |
| Benchmarks & Docker build | `performance-optimization`, `ci-cd-and-automation` |
| Pre-checkpoint verification | `code-review-and-quality` |

---

## Task Breakdown

### Phase 1: Foundation, Config & Domain Contracts

#### Task 1: Project Dependencies, Typed Config & Changelog Setup
**Description:** Add required crates to `Cargo.toml` (`csv`, `calamine`, `rayon`, `chrono`, `regex`, `aws-sdk-s3`, `aws-config`, `reqwest`, `sha2`, `hex`, `metrics`, `metrics-exporter-prometheus`, `sqlx` / `redis` as needed alongside `laravel-rust` features), create typed `Ingest` config section in `src/config/ingest.rs`, update `.env.example`, and initialize `CHANGELOG.md`.
- **Skills:** `writing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] `src/config/ingest.rs` defines typed `Section` structs for Redis stream, chunking, concurrency, S3/MinIO, and metrics port with sensible defaults matching PRD Section 10.
  - [ ] `.env.example` documents all IronIngest environment variables without hardcoded secrets.
  - [ ] `CHANGELOG.md` is initialized and records Phase 1 setup.
- **Verification:**
  - [ ] `cargo check` succeeds without errors.
  - [ ] `cargo clippy --all-targets` passes cleanly.
- **Dependencies:** None
- **Files likely touched:** `Cargo.toml`, `src/config/mod.rs`, `src/config/ingest.rs`, `.env.example`, `CHANGELOG.md`
- **Estimated scope:** Medium (5 files)

#### Task 2: Domain Contracts, Queue Payload & Unified Error Hierarchy
**Description:** Define strongly-typed structs for the Redis Stream `IngestionJob` payload (PRD Section 5.1), webhook callback payload (PRD Section 5.3), error report row (PRD Section 5.2), job status enum, and unified `IngestError` using `thiserror` with error classification (`is_transient()`, `is_fatal()`, `is_policy_violation()`).
- **Skills:** `writing-laravel-rust-apps`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] `IngestionJob` deserializes the exact JSON contract in PRD Section 5.1 (including optional `sheet_name`, `conflict_resolution`, `execution_policy`, `notification`).
  - [ ] `WebhookPayload` serializes the exact JSON contract in PRD Section 5.3.
  - [ ] `IngestError` covers transient infra, fatal ingestion, row validation, and threshold policy violations with zero panics.
- **Verification:**
  - [ ] `cargo test ingest::payload` passes JSON round-trip and edge-case deserialization tests.
- **Dependencies:** Task 1
- **Files likely touched:** `src/support/mod.rs`, `src/support/ingest/mod.rs`, `src/support/ingest/payload.rs`, `src/support/ingest/error.rs`, `src/lib.rs`
- **Estimated scope:** Medium (5 files)

### Checkpoint 1: Foundation
- [ ] `cargo check` and `cargo test` pass cleanly.
- [ ] `cargo clippy --all-targets` has zero warnings.
- [ ] `CHANGELOG.md` and `tasks/todo.md` updated.

---

### Phase 2: Multi-Source Streaming Fetcher & Modular Parsers (FR-02, FR-03)

#### Task 3: Multi-Source Streaming File Downloader (`file://`, `s3://`, `minio://`)
**Description:** Implement `StorageFetcher` that opens an `AsyncRead` stream for local files (`file:///...`) and S3/MinIO objects (`s3://...`, `minio://...`) using `aws-sdk-s3` `ByteStream::into_async_read()`, wrapped in a configurable bounded buffer (default 8 MB) with zero full-file RAM buffering.
- **Skills:** `writing-laravel-rust-apps`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Supports `file://`, `s3://`, and `minio://` (with custom endpoint + path-style addressing).
  - [ ] Enforces configurable read buffer limit without loading full file into memory.
  - [ ] Returns typed `IngestError` on missing file, invalid URI, or transient S3 network error.
- **Verification:**
  - [ ] `cargo test ingest::storage` passes local streaming and URI parsing tests.
- **Dependencies:** Task 2
- **Files likely touched:** `src/services/mod.rs`, `src/services/ingest/mod.rs`, `src/services/ingest/storage.rs`
- **Estimated scope:** Small (3 files)

#### Task 4: Streaming CSV Parser & Chunk Producer
**Description:** Implement a streaming CSV reader (`csv` crate) running on a blocking task that reads from a bridged stream, supports custom delimiter (`,`, `;`, `|`, `\t`), quote char, header auto-detection, skips empty rows, and sends chunks of `batch_size` (default 5,000) raw records over a bounded `mpsc` channel.
- **Skills:** `writing-laravel-rust-apps`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Handles comma, semicolon, pipe, and tab delimiters plus quoted fields containing delimiters/newlines.
  - [ ] Streams records into bounded chunks without retaining previous chunks in memory.
  - [ ] Preserves 1-based `row_number` for accurate error reporting.
- **Verification:**
  - [ ] `cargo test ingest::csv_stream` passes delimiter, quoting, empty-line, and chunk-boundary unit tests.
- **Dependencies:** Task 3
- **Files likely touched:** `src/services/ingest/csv_stream.rs`, `src/services/ingest/mod.rs`
- **Estimated scope:** Small (2 files)

#### Task 5: Streaming XLSX Parser via `calamine`
**Description:** Implement an XLSX sheet iterator using `calamine::Reader` that opens the requested `sheet_name` (or first active sheet when `None`), streams rows in chunks matching the CSV chunk contract, and converts Excel cell types cleanly into normalized string/typed representations.
- **Skills:** `writing-laravel-rust-apps`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Reads only the target sheet via iterator without materializing the whole workbook into a `Vec`.
  - [ ] Maps missing sheet names to a clear fatal `IngestError`.
  - [ ] Emits the same `RawChunk` structure as `csv_stream.rs` for unified downstream processing.
- **Verification:**
  - [ ] `cargo test ingest::xlsx_stream` passes with a generated/fixture `.xlsx` file.
- **Dependencies:** Task 4
- **Files likely touched:** `src/services/ingest/xlsx_stream.rs`, `src/services/ingest/mod.rs`
- **Estimated scope:** Small (2 files)

### Checkpoint 2: Streaming Ingestion & Parsers
- [ ] CSV and XLSX parsers both produce identical `RawChunk` streams.
- [ ] All parser unit tests pass; `cargo clippy --all-targets` clean.
- [ ] `CHANGELOG.md` and `tasks/todo.md` updated.

---

### Phase 3: Parallel Validation, Sanitization & Error Collector (FR-04)

#### Task 6: Rayon Parallel Validator, Column Mapper & Error Collector
**Description:** Implement chunk-level parallel validation and sanitization using `rayon::par_iter()` inside `spawn_blocking`. Supports Integer, Float, String, Boolean, Date (`YYYY-MM-DD`), and Datetime (ISO-8601) validation; trims whitespace, strips `\0` null bytes, verifies valid UTF-8, maps source headers via `column_mapping`, enforces `strict_mode` and `max_error_threshold_percent`, and streams invalid rows to a bounded/spilled CSV error collector (`row_number,failed_field,raw_value,error_reason`).
- **Skills:** `writing-laravel-rust-apps`, `validation-and-input`, `security-and-hardening`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Parallelized via `rayon` without blocking `tokio` worker threads.
  - [ ] Validates all 6 data types and sanitizes whitespace/null bytes/UTF-8.
  - [ ] Stops immediately on first error when `strict_mode = true`, or aborts with `ThresholdExceeded` when error ratio exceeds `max_error_threshold_percent`.
  - [ ] Produces valid CSV error report matching PRD Section 5.2 schema and computes SHA-256 checksum.
- **Verification:**
  - [ ] `cargo test ingest::validator` passes type checks, edge dates (`2026-02-30`), `NaN` floats, strict mode, threshold violation, and CSV report formatting tests.
- **Dependencies:** Task 4
- **Files likely touched:** `src/services/ingest/validator.rs`, `src/services/ingest/error_collector.rs`, `src/services/ingest/mod.rs`
- **Estimated scope:** Medium (3 files)

### Checkpoint 3: Validation Engine
- [ ] All validator and error collector unit tests pass.
- [ ] `cargo clippy --all-targets` clean.
- [ ] `CHANGELOG.md` and `tasks/todo.md` updated.

---

### Phase 4: High-Throughput PostgreSQL Sink (FR-05)

#### Task 7: SQL Identifier Guard & PostgreSQL Binary `COPY` Sink
**Description:** Implement safe SQL identifier validation + PostgreSQL `information_schema.columns` type introspection, and implement the primary `COPY {table} ({columns}) FROM STDIN (FORMAT BINARY)` streaming writer using `sqlx::postgres::PgPool`.
- **Skills:** `writing-laravel-rust-apps`, `database-and-models`, `security-and-hardening`
- **Acceptance criteria:**
  - [ ] Rejects any table or column identifier failing strict allow-list validation (prevents SQL injection).
  - [ ] Introspects target table column types from PostgreSQL to drive typed validation and binary encoding.
  - [ ] Streams validated chunks via PostgreSQL Binary `COPY` inside a per-chunk transaction.
- **Verification:**
  - [ ] `cargo test ingest::postgres_copy` passes identifier guard unit tests and binary COPY encoder tests.
- **Dependencies:** Task 6
- **Files likely touched:** `src/services/ingest/postgres_copy.rs`, `src/services/ingest/sink.rs`, `src/services/ingest/mod.rs`
- **Estimated scope:** Medium (3 files)

#### Task 8: PostgreSQL Bulk `UNNEST` Upsert Sink & Chunk Failure Fallback
**Description:** Implement the parameterized `INSERT INTO {table} (...) SELECT * FROM UNNEST($1::..., $2::...) ON CONFLICT ({conflict_columns}) DO UPDATE SET ...` upsert writer, plus per-chunk transaction fallback (row-by-row isolation into error collector when a DB constraint error hits a chunk in non-strict mode).
- **Skills:** `writing-laravel-rust-apps`, `database-and-models`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Supports `INSERT` (Binary COPY) and `UPSERT` (`UNNEST ... ON CONFLICT DO UPDATE`) conflict resolution modes.
  - [ ] All values are bound as typed parameters (zero string interpolation of row values).
  - [ ] When a chunk fails on a DB constraint in `strict_mode = false`, isolates failing rows into the error report instead of losing valid rows in the chunk.
- **Verification:**
  - [ ] `cargo test ingest::postgres_upsert` passes SQL builder, conflict clause, and fallback logic tests.
- **Dependencies:** Task 7
- **Files likely touched:** `src/services/ingest/postgres_upsert.rs`, `src/services/ingest/sink.rs`
- **Estimated scope:** Small (2 files)

### Checkpoint 4: Database Sink
- [ ] Both COPY and UPSERT sinks compile cleanly and pass unit tests.
- [ ] Security review confirms zero SQL injection surface.
- [ ] `CHANGELOG.md` and `tasks/todo.md` updated.

---

### Phase 5: Telemetry, Notifications & End-to-End Job Action (FR-06, NFR-6.2)

#### Task 9: Redis Progress Tracker, S3 Error Report Uploader & Webhook Dispatcher
**Description:** Implement `RedisProgressTracker` (`HSET ingest:progress:{job_id} current_row ... total_rows ... percentage ...` throttled by N rows or T seconds), S3/local error report uploader (`errors_{job_id}.csv` + SHA-256), and `WebhookDispatcher` using `reqwest` (`rustls-tls`) with `secret_token` header/signature and up to 3 retries on non-2xx responses.
- **Skills:** `writing-laravel-rust-apps`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Updates Redis hash `ingest:progress:{job_id}` at configurable interval without flooding Redis.
  - [ ] Uploads `errors_{job_id}.csv` only when invalid rows > 0 and returns URL + SHA-256 checksum.
  - [ ] Retries webhook HTTP POST up to 3 times with backoff on non-2xx or network error.
- **Verification:**
  - [ ] `cargo test ingest::notifier` passes webhook retry tests (using local mock HTTP server) and progress payload tests.
- **Dependencies:** Task 2, Task 3
- **Files likely touched:** `src/services/ingest/notifier.rs`, `src/services/ingest/mod.rs`
- **Estimated scope:** Small (2 files)

#### Task 10: Structured JSON Tracing & Prometheus Metrics Endpoint
**Description:** Configure structured JSON logging with `tracing` spans carrying `job_id` and `organization_id`, and register Prometheus metrics (`ironingest_jobs_total`, `ironingest_rows_processed_total`, `ironingest_batch_processing_duration_seconds`, `ironingest_memory_allocated_bytes`) exposed on `:9100/metrics` (configurable via `HTTP_METRICS_PORT`).
- **Skills:** `writing-laravel-rust-apps`, `observability-and-instrumentation`
- **Acceptance criteria:**
  - [ ] All 4 PRD Prometheus metrics are recorded with exact metric names and labels.
  - [ ] Dedicated lightweight metrics endpoint serves Prometheus text format at `/metrics`.
  - [ ] Every job execution is instrumented with `tracing::info_span!("ingest_job", job_id, organization_id)`.
- **Verification:**
  - [ ] `cargo test ingest::metrics` verifies metric recording and `/metrics` output format.
- **Dependencies:** Task 1
- **Files likely touched:** `src/services/ingest/metrics.rs`, `src/services/ingest/mod.rs`
- **Estimated scope:** Small (2 files)

#### Task 11: End-to-End Job Processing Action (`process_job`)
**Description:** Implement `src/actions/ingest/process_job.rs` tying together Steps A–G: open stream → introspect schema → dispatch CSV/XLSX parser → Rayon validate chunks → Postgres COPY/UPSERT sink → update Redis progress & Prometheus metrics → upload error report → send webhook callback.
- **Skills:** `writing-laravel-rust-apps`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Executes full Steps A–G pipeline with bounded channel backpressure.
  - [ ] Correctly sets final status (`COMPLETED`, `COMPLETED_WITH_WARNINGS`, `FAILED`, `FAILED_THRESHOLD_EXCEEDED`).
  - [ ] Records accurate `total_rows_read`, `valid_rows_inserted`, `invalid_rows_skipped`, `rows_per_second`, and timestamps.
- **Verification:**
  - [ ] `cargo test ingest::process_job` passes end-to-end local fixture tests (clean CSV, dirty CSV with warnings, strict mode abort, threshold abort).
- **Dependencies:** Task 5, Task 6, Task 8, Task 9, Task 10
- **Files likely touched:** `src/actions/mod.rs`, `src/actions/ingest/mod.rs`, `src/actions/ingest/process_job.rs`
- **Estimated scope:** Medium (3 files)

### Checkpoint 5: End-to-End Pipeline
- [ ] Full single-job pipeline runs end-to-end with telemetry and notifications.
- [ ] All unit and pipeline tests pass; `cargo clippy --all-targets` clean.
- [ ] `CHANGELOG.md` and `tasks/todo.md` updated.

---

### Phase 6: Redis Streams Daemon Worker & Crash Recovery (FR-01)

#### Task 12: Redis Streams Consumer, `XAUTOCLAIM` Recovery & DLQ
**Description:** Implement `RedisStreamConsumer` that ensures the consumer group exists (`XGROUP CREATE ... MKSTREAM`), consumes jobs with `XREADGROUP` (`COUNT` + `BLOCK`), periodically reclaims stuck pending jobs (`XAUTOCLAIM` when idle > `REDIS_CLAIM_IDLE_MS`), applies exponential backoff (1s → 2s → 4s → max 30s) on transient errors without ACKing, routes exhausted/fatal jobs to DLQ + `XACK`, and ACKs completed jobs.
- **Skills:** `writing-laravel-rust-apps`, `queues-and-workflows`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Auto-creates stream and consumer group safely (ignores `BUSYGROUP`).
  - [ ] Distinguishes transient infra errors (retry with backoff, no ACK) from fatal errors (mark failed, webhook, ACK).
  - [ ] Reclaims idle PEL messages via `XAUTOCLAIM`.
- **Verification:**
  - [ ] `cargo test ingest::consumer` passes backoff, state-machine, and DLQ routing tests.
- **Dependencies:** Task 11
- **Files likely touched:** `src/services/ingest/consumer.rs`, `src/services/ingest/mod.rs`
- **Estimated scope:** Medium (2 files)

#### Task 13: `ingest:work` Console Daemon Command & Graceful Shutdown
**Description:** Create `src/console/ingest_worker.rs` registering `#[command("ingest:work")]` in `src/console/mod.rs`. Starts the Prometheus metrics server, bounds concurrency via `tokio::sync::Semaphore` (`MAX_CONCURRENT_JOBS`), and listens for `SIGINT`/`SIGTERM` to stop claiming new jobs and finish in-flight chunks cleanly before exiting.
- **Skills:** `writing-laravel-rust-apps`, `queues-and-workflows`
- **Acceptance criteria:**
  - [ ] `cargo run -- ingest:work` boots the worker daemon and metrics endpoint.
  - [ ] Enforces `MAX_CONCURRENT_JOBS` concurrency ceiling.
  - [ ] Graceful shutdown finishes active chunk(s) and exits with code 0 on `SIGINT`/`SIGTERM`.
- **Verification:**
  - [ ] `cargo test console::ingest_worker` passes graceful shutdown token tests.
  - [ ] Manual check: `cargo run -- list` shows `ingest:work`.
- **Dependencies:** Task 12
- **Files likely touched:** `src/console/ingest_worker.rs`, `src/console/mod.rs`
- **Estimated scope:** Small (2 files)

### Checkpoint 6: Worker Daemon Complete
- [ ] Worker boots via `ingest:work`, consumes from Redis Streams, handles `XAUTOCLAIM`, and shuts down gracefully.
- [ ] `cargo clippy --all-targets` & `cargo fmt --check` clean.
- [ ] `CHANGELOG.md` and `tasks/todo.md` updated.

---

### Phase 7: Integration Tests, Benchmarks & Containerization

#### Task 14: Integration Tests (100k-Row Pipeline & Crash Recovery)
**Description:** Build integration tests under `tests/` verifying a 100,000-row CSV ingestion (including intentional invalid rows) into PostgreSQL + error report verification, and a simulated worker crash + `XAUTOCLAIM` recovery test.
- **Skills:** `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] `tests/integration_csv_test.rs` verifies 100k rows land accurately in Postgres with invalid rows captured in error report.
  - [ ] `tests/integration_recovery_test.rs` verifies stale PEL message is reclaimed by a second consumer via `XAUTOCLAIM`.
  - [ ] Tests are cleanly gated (e.g., `#[ignore]` or testcontainers-driven) so `cargo test` stays fast when Docker is unavailable.
- **Verification:**
  - [ ] `cargo test --tests` passes.
- **Dependencies:** Task 13
- **Files likely touched:** `tests/common/mod.rs`, `tests/integration_csv_test.rs`, `tests/integration_recovery_test.rs`
- **Estimated scope:** Medium (3 files)

#### Task 15: Criterion Parser Benchmark & Production `Dockerfile`
**Description:** Add `benches/parser_benchmark.rs` benchmarking 1,000,000 CSV records (verifying >= 60k rows/sec/core and stable RSS), and create a multi-stage `Dockerfile` targeting minimal Linux (Distroless/Scratch) runtime image.
- **Skills:** `performance-optimization`, `ci-cd-and-automation`
- **Acceptance criteria:**
  - [ ] `cargo bench --bench parser_benchmark` compiles and reports throughput for 1M CSV records.
  - [ ] Multi-stage `Dockerfile` builds release binary cleanly for Linux with non-root user and exposes metrics port `9100`.
- **Verification:**
  - [ ] `cargo test --benches` compiles benchmark cleanly.
  - [ ] `cargo clippy --all-targets` and `cargo fmt --check` pass.
- **Dependencies:** Task 14
- **Files likely touched:** `benches/parser_benchmark.rs`, `Cargo.toml`, `Dockerfile`
- **Estimated scope:** Small (3 files)

### Checkpoint 7: Production Ready (Engine Complete)
- [ ] All acceptance criteria across FR-01 through FR-06 and NFR-6.1 through NFR-6.3 verified.
- [ ] All unit, feature, and integration tests pass.
- [ ] `CHANGELOG.md` and `tasks/todo.md` completely up to date.

---

### Phase 8: Web UI Dashboard & Control Plane (Inertia + React + TypeScript)

> Executed **after** Phase 1–7 (IronIngest Engine) is 100% complete and verified.

#### Task 16: Ingestion Job Model, Migration & Upload/Submit Endpoint
**Description:** Add `ingestion_jobs` database migration and `IngestionJobRecord` model (with factory & authorization policy in `src/models/ingestion_job.rs`) plus resource-oriented handlers (`index`, `create`, `store`, `show`) to upload CSV/XLSX files to configured storage and enqueue jobs onto Redis Stream `ingest:jobs`.
- **Skills:** `writing-laravel-rust-apps`, `database-and-models`, `validation-and-input`, `auth-and-authorization`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Authenticated users can upload a CSV/XLSX file with target table & column mapping and submit it to Redis Stream `ingest:jobs`.
  - [ ] Tenant/user authorization policy isolates jobs cleanly (`404` on cross-tenant access).
  - [ ] Feature tests cover unauthenticated, unauthorized, invalid upload, and happy path.
- **Verification:**
  - [ ] `cargo test ingestion_jobs` passes all HTTP feature tests.
- **Dependencies:** Checkpoint 7
- **Files likely touched:** `database/migrations/*_create_ingestion_jobs_table.rs`, `src/models/ingestion_job.rs`, `src/http/handlers/ingestion_jobs.rs`, `src/routes/web.rs`, `tests/ingestion_jobs.rs`
- **Estimated scope:** Medium (5 files)

#### Task 17: Real-Time Progress Endpoint & Error Report Download Sub-Resource
**Description:** Add thin sub-resource handlers for reading live progress from Redis (`ingest:progress:{job_id}`) and streaming/downloading `errors_{job_id}.csv` from S3/local storage (`src/http/handlers/ingestion_job_progress.rs`, `src/http/handlers/ingestion_job_error_reports.rs`).
- **Skills:** `writing-laravel-rust-apps`, `auth-and-authorization`, `testing-laravel-rust-apps`
- **Acceptance criteria:**
  - [ ] Progress endpoint returns real-time `current_row`, `total_rows`, `percentage`, and job status.
  - [ ] Error report download streams CSV with `Content-Disposition: attachment` and enforces authorization.
- **Verification:**
  - [ ] `cargo test ingestion_job_progress` and `cargo test ingestion_job_error_reports` pass.
- **Dependencies:** Task 16
- **Files likely touched:** `src/http/handlers/ingestion_job_progress.rs`, `src/http/handlers/ingestion_job_error_reports.rs`, `src/routes/web.rs`, `tests/ingestion_job_artifacts.rs`
- **Estimated scope:** Medium (4 files)

#### Task 18: Inertia React Dashboard UI (Upload, Live Progress & Error Report Download)
**Description:** Build production-quality Inertia v3 + React + TypeScript + Tailwind pages (`resources/js/pages/Ingest/Index.tsx`, `Create.tsx`, `Show.tsx`) allowing users to upload CSV/XLSX files, configure mapping/policy, watch real-time progress bars & metrics, and download error reports.
- **Skills:** `inertia-frontend`, `frontend-ui-engineering`, `modern-web-guidance`
- **Acceptance criteria:**
  - [ ] Upload form validates file type, delimiter, target table, and column mapping with accessible error states.
  - [ ] Job detail page polls/streams live progress (`current_row`, `percentage`, `rows_per_second`) and displays a one-click download button for `errors_{job_id}.csv` when warnings occur.
  - [ ] Frontend typecheck, lint, and production build pass cleanly.
- **Verification:**
  - [ ] `npm run types:check`, `npm run check`, and `npm run build` succeed with zero errors.
- **Dependencies:** Task 17
- **Files likely touched:** `resources/js/pages/Ingest/Index.tsx`, `resources/js/pages/Ingest/Create.tsx`, `resources/js/pages/Ingest/Show.tsx`
- **Estimated scope:** Medium (3 files)

### Checkpoint 8: Full-Stack Complete (Engine + Web Dashboard)
- [ ] All backend (`cargo test`, `cargo clippy --all-targets`) and frontend (`npm run types:check`, `npm run check`, `npm run build`) checks pass.
- [ ] End-to-end flow from Web UI upload → Redis Stream → IronIngest Worker → Postgres → Live Progress → Error Report download verified.
- [ ] `CHANGELOG.md` and `tasks/todo.md` completely up to date.

---

## Risks and Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| **Dynamic SQL injection via `table_name` / `column_mapping`** | High | Strict identifier allow-list regex + PostgreSQL `information_schema` verification before any query execution; parameter binding for all row values. |
| **Memory spike (RSS > 64 MB) on 2 GB XLSX/CSV or huge error reports** | High | Bounded `mpsc` channel capacity (2–4 chunks), 8 MB streaming read buffer, and spill-to-temp-file for error collector when invalid rows exceed threshold. |
| **Tokio runtime starvation during CPU-heavy parsing/validation** | Medium | Run `csv`/`calamine` I/O parsing and `rayon` parallel validation inside `tokio::task::spawn_blocking`, never directly on async worker threads. |
| **`calamine` XLSX streaming requires `Seek` reader** | Medium | Stream S3 XLSX into a bounded temporary file (unlinked on drop) rather than heap RAM so RSS stays well below 64 MB even for large `.xlsx` files. |
| **WSL toolchain path** | Low | Run all `cargo` / `rustc` commands via WSL (`wsl bash -lc "cd /mnt/d/Laravel/IronIngest && ..."`). |

---

## Resolved Decisions (Confirmed by User)

1. **Scope:** Focus 100% on Phase 1–7 (**IronIngest Engine**) first, followed by Phase 8 (**Inertia + React Web Dashboard** for file upload, live progress monitoring, and error report download).
2. **Column Type Schema:** Automatically introspect target table column types from PostgreSQL `information_schema.columns` (with clean extensibility if explicit overrides are ever needed).
3. **Toolchain Environment:** Rust (`cargo 1.100.1`, `rustc 1.100.1`) runs in WSL (`/mnt/d/Laravel/IronIngest`).
