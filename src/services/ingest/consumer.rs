use std::time::Duration;

use redis::streams::{StreamAutoClaimOptions, StreamAutoClaimReply, StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, Value};

use crate::config::ingest::Ingest;
use crate::support::ingest::{IngestError, IngestionJob, Result, WebhookPayload};

const INITIAL_BACKOFF_SECS: u64 = 1;
const MAX_BACKOFF_SECS: u64 = 30;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamMessage {
    pub id: String,
    pub raw_payload: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageDisposition {
    Ack,
    RetryWithoutAck,
    DeadLetterAndAck,
}

#[derive(Debug, Clone)]
pub struct ExponentialBackoff {
    current_secs: u64,
    max_secs: u64,
}

impl Default for ExponentialBackoff {
    fn default() -> Self {
        Self::new(INITIAL_BACKOFF_SECS, MAX_BACKOFF_SECS)
    }
}

impl ExponentialBackoff {
    pub fn new(initial_secs: u64, max_secs: u64) -> Self {
        Self {
            current_secs: initial_secs.max(1),
            max_secs: max_secs.max(initial_secs.max(1)),
        }
    }

    pub fn next_delay(&mut self) -> Duration {
        let delay = Duration::from_secs(self.current_secs);
        self.current_secs = self.current_secs.saturating_mul(2).min(self.max_secs);
        delay
    }

    pub fn reset(&mut self) {
        self.current_secs = INITIAL_BACKOFF_SECS;
    }
}

pub fn decide_disposition(outcome: &Result<WebhookPayload>) -> MessageDisposition {
    match outcome {
        Ok(_) => MessageDisposition::Ack,
        Err(err) if err.is_transient() => MessageDisposition::RetryWithoutAck,
        Err(_) => MessageDisposition::DeadLetterAndAck,
    }
}

#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    pub stream_key: String,
    pub dlq_stream_key: String,
    pub group_name: String,
    pub consumer_name: String,
    pub block_ms: usize,
    pub claim_idle_ms: u64,
}

impl ConsumerConfig {
    pub fn from_ingest_config(config: &Ingest) -> Self {
        Self {
            stream_key: config.redis_stream_key.clone(),
            dlq_stream_key: format!("{}:dlq", config.redis_stream_key),
            group_name: config.redis_consumer_group.clone(),
            consumer_name: config.redis_consumer_name.clone(),
            block_ms: config.redis_block_ms as usize,
            claim_idle_ms: config.redis_claim_idle_ms,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RedisStreamConsumer {
    client: redis::Client,
    config: ConsumerConfig,
}

impl RedisStreamConsumer {
    pub fn new(redis_url: &str, config: ConsumerConfig) -> Result<Self> {
        let client = redis::Client::open(redis_url)
            .map_err(|err| IngestError::TransientRedis(format!("failed opening redis client: {err}")))?;
        Ok(Self { client, config })
    }

    pub fn config(&self) -> &ConsumerConfig {
        &self.config
    }

    pub async fn ensure_group(&self) -> Result<()> {
        let mut conn = self.connection().await?;
        let outcome: redis::RedisResult<String> = conn
            .xgroup_create_mkstream(&self.config.stream_key, &self.config.group_name, "0")
            .await;

        match outcome {
            Ok(_) => Ok(()),
            Err(err) if err.to_string().contains("BUSYGROUP") => Ok(()),
            Err(err) => Err(IngestError::TransientRedis(err.to_string())),
        }
    }

    pub async fn enqueue_job(&self, job: &IngestionJob) -> Result<String> {
        let payload = serde_json::to_string(job).map_err(|err| IngestError::InvalidPayload(err.to_string()))?;
        let mut conn = self.connection().await?;

        conn.xadd(&self.config.stream_key, "*", &[("payload", payload.as_str())])
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))
    }

    pub async fn read_group(&self, count: usize) -> Result<Vec<StreamMessage>> {
        let mut conn = self.connection().await?;
        let opts = StreamReadOptions::default()
            .group(&self.config.group_name, &self.config.consumer_name)
            .count(count.max(1))
            .block(self.config.block_ms);

        let reply: StreamReadReply = conn
            .xread_options(&[&self.config.stream_key], &[">"], &opts)
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        let mut messages = Vec::new();
        for key in reply.keys {
            for entry in key.ids {
                if let Some(raw_payload) = extract_payload_field(&entry.map) {
                    messages.push(StreamMessage {
                        id: entry.id,
                        raw_payload,
                    });
                }
            }
        }

        Ok(messages)
    }

    pub async fn autoclaim_stale(&self, count: usize) -> Result<Vec<StreamMessage>> {
        let mut conn = self.connection().await?;
        let opts = StreamAutoClaimOptions::default().count(count.max(1));

        let reply: StreamAutoClaimReply = conn
            .xautoclaim_options(
                &self.config.stream_key,
                &self.config.group_name,
                &self.config.consumer_name,
                self.config.claim_idle_ms,
                "0-0",
                opts,
            )
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        let mut messages = Vec::new();
        for entry in reply.claimed {
            if let Some(raw_payload) = extract_payload_field(&entry.map) {
                messages.push(StreamMessage {
                    id: entry.id,
                    raw_payload,
                });
            }
        }

        Ok(messages)
    }

    pub async fn ack(&self, message_id: &str) -> Result<()> {
        let mut conn = self.connection().await?;
        let _: usize = conn
            .xack(&self.config.stream_key, &self.config.group_name, &[message_id])
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;
        Ok(())
    }

    pub async fn dead_letter_and_ack(&self, message: &StreamMessage, reason: &str) -> Result<()> {
        let mut conn = self.connection().await?;
        let _: String = conn
            .xadd(
                &self.config.dlq_stream_key,
                "*",
                &[
                    ("original_id", message.id.as_str()),
                    ("payload", message.raw_payload.as_str()),
                    ("error_reason", reason),
                ],
            )
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))?;

        self.ack(&message.id).await
    }

    async fn connection(&self) -> Result<redis::aio::MultiplexedConnection> {
        self.client
            .get_multiplexed_async_connection()
            .await
            .map_err(|err| IngestError::TransientRedis(err.to_string()))
    }
}

fn extract_payload_field(map: &std::collections::HashMap<String, Value>) -> Option<String> {
    match map.get("payload") {
        Some(Value::BulkString(bytes)) => String::from_utf8(bytes.clone()).ok(),
        Some(Value::SimpleString(text)) => Some(text.clone()),
        _ => None,
    }
}
