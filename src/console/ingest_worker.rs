use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use laravel::config::Section;
use laravel::console::{Console, command};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

use crate::actions::ingest::{JobDependencies, process_job};
use crate::config::ingest::Ingest;
use crate::services::ingest::{
    ConsumerConfig, ErrorReportUploader, ExponentialBackoff, MessageDisposition, PostgresSink, ProgressTracker,
    RedisStreamConsumer, StorageFetcher, StreamMessage, WebhookDispatcher, decide_disposition,
    init_prometheus_recorder, spawn_metrics_server,
};
use crate::support::ingest::IngestionJob;

/// Run the IronIngest Redis Streams worker daemon.
#[command("ingest:work")]
pub async fn ingest_work(config: Section<Ingest>, console: &mut Console) -> laravel::Result<()> {
    let ingest_config = (*config).clone();

    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/0".into());
    let database_url = std::env::var("DATABASE_URL")
        .map_err(|_| std::io::Error::other("DATABASE_URL must be configured to run ingest:work"))?;

    let pool = PgPoolOptions::new()
        .min_connections(2)
        .max_connections(20)
        .acquire_timeout(Duration::from_secs(30))
        .connect(&database_url)
        .await
        .map_err(|err| std::io::Error::other(format!("failed connecting to PostgreSQL: {err}")))?;

    let consumer = RedisStreamConsumer::new(&redis_url, ConsumerConfig::from_ingest_config(&ingest_config))
        .map_err(|err| std::io::Error::other(err.to_string()))?;
    consumer
        .ensure_group()
        .await
        .map_err(|err| std::io::Error::other(err.to_string()))?;

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let metrics_handle = init_prometheus_recorder().map_err(|err| std::io::Error::other(err.to_string()))?;
    let metrics_addr = spawn_metrics_server(ingest_config.metrics_port, metrics_handle, shutdown_rx.clone())
        .await
        .map_err(|err| std::io::Error::other(err.to_string()))?;

    console.info(format!(
        "IronIngest worker '{}' listening on stream '{}' (group '{}', metrics http://{metrics_addr}/metrics)",
        ingest_config.redis_consumer_name, ingest_config.redis_stream_key, ingest_config.redis_consumer_group
    ));

    let signal_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!(event = "worker_shutdown_requested", "graceful shutdown signal received");
        let _ = signal_tx.send(true);
    });

    let semaphore = Arc::new(Semaphore::new(ingest_config.max_concurrent_jobs.max(1)));
    let mut in_flight = JoinSet::new();
    let mut backoff = ExponentialBackoff::default();
    let mut last_claim = tokio::time::Instant::now();
    let claim_interval = Duration::from_millis(ingest_config.redis_claim_idle_ms.clamp(5_000, 60_000));

    loop {
        while in_flight.try_join_next().is_some() {}

        if *shutdown_rx.borrow() {
            break;
        }

        let available_slots = semaphore.available_permits();
        if available_slots == 0 {
            tokio::select! {
                _ = in_flight.join_next() => {}
                _ = wait_for_shutdown_flag(shutdown_rx.clone()) => break,
            }
            continue;
        }

        let mut messages = Vec::new();

        if last_claim.elapsed() >= claim_interval {
            last_claim = tokio::time::Instant::now();
            match consumer.autoclaim_stale(available_slots).await {
                Ok(claimed) => messages.extend(claimed),
                Err(err) => {
                    warn!(event = "autoclaim_failed", error = %err, "failed reclaiming stale PEL jobs");
                }
            }
        }

        if messages.is_empty() {
            match consumer.read_group(available_slots).await {
                Ok(batch) => {
                    backoff.reset();
                    messages.extend(batch);
                }
                Err(err) => {
                    let delay = backoff.next_delay();
                    warn!(
                        event = "redis_read_failed",
                        error = %err,
                        backoff_secs = delay.as_secs(),
                        "transient Redis error; backing off"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = wait_for_shutdown_flag(shutdown_rx.clone()) => break,
                    }
                    continue;
                }
            }
        }

        for message in messages {
            let Ok(permit) = Arc::clone(&semaphore).acquire_owned().await else {
                break;
            };

            let worker_consumer = consumer.clone();
            let worker_pool = pool.clone();
            let worker_config = ingest_config.clone();
            let worker_redis_url = redis_url.clone();

            in_flight.spawn(async move {
                let _permit = permit;
                handle_stream_message(
                    message,
                    &worker_consumer,
                    worker_pool,
                    &worker_config,
                    &worker_redis_url,
                )
                .await;
            });
        }
    }

    info!(
        event = "worker_draining",
        in_flight = in_flight.len(),
        "waiting for active ingestion jobs to finish current chunks"
    );
    while in_flight.join_next().await.is_some() {}

    let _ = shutdown_tx.send(true);
    console.success("IronIngest worker shut down cleanly.");
    Ok(())
}

async fn handle_stream_message(
    message: StreamMessage,
    consumer: &RedisStreamConsumer,
    pool: sqlx::PgPool,
    config: &Ingest,
    redis_url: &str,
) {
    let received_at = Utc::now();

    let job = match IngestionJob::from_json(&message.raw_payload) {
        Ok(job) => job,
        Err(err) => {
            error!(event = "invalid_stream_payload", message_id = %message.id, error = %err, "sending malformed job to DLQ");
            let _ = consumer.dead_letter_and_ack(&message, &err.to_string()).await;
            return;
        }
    };

    let progress = ProgressTracker::from_redis_url(redis_url).unwrap_or_else(|_| ProgressTracker::noop());
    let mut deps = JobDependencies {
        storage: StorageFetcher::from_config(config),
        sink: PostgresSink::new(pool),
        progress,
        uploader: ErrorReportUploader::from_config(config),
        webhook: WebhookDispatcher::new(),
    };

    let outcome = process_job(&job, received_at, &mut deps).await;

    match decide_disposition(&outcome) {
        MessageDisposition::Ack => {
            if let Err(err) = consumer.ack(&message.id).await {
                warn!(event = "redis_ack_failed", message_id = %message.id, error = %err, "failed ACKing completed job");
            }
        }
        MessageDisposition::RetryWithoutAck => {
            warn!(
                event = "job_left_pending_for_retry",
                message_id = %message.id,
                job_id = %job.job_id,
                "transient infrastructure error; leaving message in PEL without ACK"
            );
        }
        MessageDisposition::DeadLetterAndAck => {
            let reason = outcome.err().map(|err| err.to_string()).unwrap_or_default();
            if let Err(err) = consumer.dead_letter_and_ack(&message, &reason).await {
                warn!(event = "dlq_write_failed", message_id = %message.id, error = %err, "failed routing job to DLQ");
            }
        }
    }
}

async fn wait_for_shutdown_flag(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();

        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut stream) = sigterm {
                    stream.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }

    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
