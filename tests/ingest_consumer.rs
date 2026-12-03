use std::time::Duration;

use app::config::ingest::Ingest;
use app::services::ingest::{ConsumerConfig, ExponentialBackoff, MessageDisposition, decide_disposition};
use app::support::ingest::{IngestError, JobArtifacts, JobMetrics, JobStatus, JobTimestamps, WebhookPayload};

fn sample_webhook_payload() -> WebhookPayload {
    WebhookPayload {
        event: "ingest.job.completed".into(),
        job_id: "job_1".into(),
        organization_id: "org_1".into(),
        target_table: "shipments".into(),
        status: JobStatus::Completed,
        timestamps: JobTimestamps {
            received_at: "2026-12-03T00:00:00.000Z".into(),
            started_at: "2026-12-03T00:00:01.000Z".into(),
            finished_at: "2026-12-03T00:00:02.000Z".into(),
            total_elapsed_ms: 1000,
        },
        metrics: JobMetrics {
            total_rows_read: 10,
            valid_rows_inserted: 10,
            invalid_rows_skipped: 0,
            rows_per_second: 10.0,
        },
        artifacts: JobArtifacts::default(),
    }
}

#[test]
fn exponential_backoff_caps_at_thirty_seconds_and_resets() {
    let mut backoff = ExponentialBackoff::default();

    assert_eq!(backoff.next_delay(), Duration::from_secs(1));
    assert_eq!(backoff.next_delay(), Duration::from_secs(2));
    assert_eq!(backoff.next_delay(), Duration::from_secs(4));
    assert_eq!(backoff.next_delay(), Duration::from_secs(8));
    assert_eq!(backoff.next_delay(), Duration::from_secs(16));
    assert_eq!(backoff.next_delay(), Duration::from_secs(30));
    assert_eq!(backoff.next_delay(), Duration::from_secs(30));

    backoff.reset();
    assert_eq!(backoff.next_delay(), Duration::from_secs(1));
}

#[test]
fn disposition_routes_success_transient_and_fatal_outcomes_per_prd() {
    assert_eq!(
        decide_disposition(&Ok(sample_webhook_payload())),
        MessageDisposition::Ack
    );

    assert_eq!(
        decide_disposition(&Err(IngestError::TransientDatabase("connection reset".into()))),
        MessageDisposition::RetryWithoutAck
    );
    assert_eq!(
        decide_disposition(&Err(IngestError::TransientRedis("timeout".into()))),
        MessageDisposition::RetryWithoutAck
    );

    assert_eq!(
        decide_disposition(&Err(IngestError::CorruptFile("bad utf8".into()))),
        MessageDisposition::DeadLetterAndAck
    );
    assert_eq!(
        decide_disposition(&Err(IngestError::ThresholdExceeded {
            error_percent: 20.0,
            max_percent: 10.0,
        })),
        MessageDisposition::DeadLetterAndAck
    );
}

#[test]
fn consumer_config_derives_dlq_stream_from_ingest_section() {
    let app = app::testing::configure().create();
    let ingest = app.config().section::<Ingest>();
    let cfg = ConsumerConfig::from_ingest_config(ingest);

    assert_eq!(cfg.stream_key, "ingest:jobs");
    assert_eq!(cfg.dlq_stream_key, "ingest:jobs:dlq");
    assert_eq!(cfg.group_name, "iron_workers");
    assert_eq!(cfg.block_ms, 2000);
    assert_eq!(cfg.claim_idle_ms, 60000);
}
