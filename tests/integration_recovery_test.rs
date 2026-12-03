mod common;

use std::time::Duration;

use app::services::ingest::{ConsumerConfig, MessageDisposition, RedisStreamConsumer, decide_disposition};
use app::support::ingest::{ConflictResolution, IngestError};

#[test]
fn crash_recovery_disposition_preserves_transient_jobs_and_dlqs_fatal_jobs() {
    let transient = Err(IngestError::TransientDatabase("connection lost mid-chunk".into()));
    assert_eq!(decide_disposition(&transient), MessageDisposition::RetryWithoutAck);

    let fatal = Err(IngestError::CorruptFile("corrupt gzip stream".into()));
    assert_eq!(decide_disposition(&fatal), MessageDisposition::DeadLetterAndAck);
}

#[tokio::test]
#[ignore = "requires live REDIS_URL Redis instance"]
async fn reclaims_stale_pending_job_via_xautoclaim_on_live_redis() {
    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/0".into());
    let stream_key = format!("ingest:test_recovery:{}", chrono::Utc::now().timestamp_millis());
    let group_name = "iron_recovery_group".to_owned();

    let worker_a = RedisStreamConsumer::new(
        &redis_url,
        ConsumerConfig {
            stream_key: stream_key.clone(),
            dlq_stream_key: format!("{stream_key}:dlq"),
            group_name: group_name.clone(),
            consumer_name: "worker_crashed".into(),
            block_ms: 500,
            claim_idle_ms: 150,
        },
    )
    .unwrap();
    worker_a.ensure_group().await.unwrap();

    let (fixture, _, _) = common::generate_csv_fixture(5, 0);
    let job = common::build_local_csv_job(
        "01JED_RECOVERY_1",
        fixture.path(),
        "shipments",
        ConflictResolution::Insert,
    );

    let enqueued_id = worker_a.enqueue_job(&job).await.unwrap();
    let claimed_by_a = worker_a.read_group(1).await.unwrap();
    assert_eq!(claimed_by_a.len(), 1);
    assert_eq!(claimed_by_a[0].id, enqueued_id);
    // Simulate worker_a crashing before sending XACK...

    tokio::time::sleep(Duration::from_millis(250)).await;

    let worker_b = RedisStreamConsumer::new(
        &redis_url,
        ConsumerConfig {
            stream_key,
            dlq_stream_key: "ingest:test_recovery:dlq".into(),
            group_name,
            consumer_name: "worker_survivor".into(),
            block_ms: 500,
            claim_idle_ms: 150,
        },
    )
    .unwrap();

    let reclaimed = worker_b.autoclaim_stale(1).await.unwrap();
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].id, enqueued_id);

    worker_b.ack(&reclaimed[0].id).await.unwrap();
}
