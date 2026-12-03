# Changelog

All notable changes, features, fixes, and architectural updates to **IronIngest** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- **Phase 1 — Task 1 (Typed Configuration):** Added `Ingest` configuration section (`#[derive(Section)]`) in `src/config/ingest.rs` exposing all PRD Section 10 environment variables (`HTTP_METRICS_PORT`, `REDIS_STREAM_KEY`, `REDIS_CONSUMER_GROUP`, `REDIS_CONSUMER_NAME`, `REDIS_BLOCK_MS`, `REDIS_CLAIM_IDLE_MS`, `DEFAULT_CHUNK_SIZE`, `MAX_CONCURRENT_JOBS`, `INGEST_IO_BUFFER_BYTES`, `AWS_ENDPOINT_URL`, `AWS_S3_FORCE_PATH_STYLE`) and documented them in `.env.example`.
- **Phase 1 — Task 2 (Domain Contracts & Error Hierarchy):** Added strongly-typed IronIngest contracts under `src/support/ingest/` (`IngestionJob`, `JobSource`, `FileSpec`, `JobDestination`, `ExecutionPolicy`, `NotificationConfig`, `ErrorReportRow`, `JobStatus`, `WebhookPayload`, `ProgressSnapshot`) and unified `thiserror`-based `IngestError` with PRD severity classification (`TransientInfrastructure`, `FatalIngestion`, `NonFatalRowData`, `PolicyViolation`).
- **Phase 1 — Verification:** Added `tests/ingest_foundation.rs` covering PRD default config, environment overrides, PRD Section 5.1 payload parsing/validation, Section 5.3 webhook serialization, and error severity classification (6/6 passing, `clippy --all-targets -D warnings` & `rustfmt` clean).
- **Plan Update:** Added **Phase 8 (Web UI Dashboard & Control Plane — Inertia/React)** covering file upload, real-time progress tracking, and error report download to `tasks/plan.md` and `tasks/todo.md`.

### Planned / Initialized
- Created structured implementation plan in `tasks/plan.md` aligning the IronIngest Engine PRD (`v1.0.0-PROD`) with the existing **Laravel for Rust** (`laravel-rust`) project architecture and installed skills.
- Created live task checklist in `tasks/todo.md` broken into 7 phases, 15 verifiable tasks, and 7 checkpoints.
- Established mandatory change-tracking policy: every completed task, feature, or update must be recorded in this changelog and checked off in `tasks/todo.md`.
