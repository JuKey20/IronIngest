use std::collections::HashMap;

use laravel::auth::Auth;
use laravel::prelude::*;
use redis::AsyncCommands;
use serde::Serialize;

use crate::models::{IngestJob, IngestJobPolicy, User};
use crate::services::ingest::ProgressTracker;

#[derive(Debug, Clone, Serialize)]
pub struct LiveProgressResponse {
    pub job_id: String,
    pub status: String,
    pub current_row: u64,
    pub total_rows: u64,
    pub percentage: f64,
    pub valid_rows_inserted: i64,
    pub invalid_rows_skipped: i64,
    pub error_report_available: bool,
    pub error_message: Option<String>,
}

pub async fn show(auth: Auth<User>, job: IngestJob) -> laravel::Result<Json<LiveProgressResponse>> {
    if let Some(user) = auth.user().await?
        && !IngestJobPolicy::view(&user, &job)
    {
        return Err(laravel::abort(404));
    }

    Ok(Json(fetch_live_progress(&job).await))
}

pub async fn fetch_live_progress(job: &IngestJob) -> LiveProgressResponse {
    let mut response = LiveProgressResponse {
        job_id: job.job_id.clone(),
        status: job.status.clone(),
        current_row: u64::try_from(job.total_rows_read).unwrap_or(0),
        total_rows: u64::try_from(job.total_rows_read).unwrap_or(0),
        percentage: if job.status.starts_with("COMPLETED") {
            100.0
        } else {
            0.0
        },
        valid_rows_inserted: job.valid_rows_inserted,
        invalid_rows_skipped: job.invalid_rows_skipped,
        error_report_available: job.error_report_path.is_some(),
        error_message: job.error_message.clone(),
    };

    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/0".into());
    let Ok(client) = redis::Client::open(redis_url) else {
        return response;
    };
    let Ok(mut conn) = client.get_multiplexed_async_connection().await else {
        return response;
    };

    let key = ProgressTracker::progress_key(&job.job_id);
    let Ok(fields): redis::RedisResult<HashMap<String, String>> = conn.hgetall(&key).await else {
        return response;
    };

    if fields.is_empty() {
        return response;
    }

    if let Some(current) = fields.get("current_row").and_then(|val| val.parse::<u64>().ok()) {
        response.current_row = current;
    }
    if let Some(total) = fields.get("total_rows").and_then(|val| val.parse::<u64>().ok()) {
        response.total_rows = total;
    }
    if let Some(pct) = fields.get("percentage").and_then(|val| val.parse::<f64>().ok()) {
        response.percentage = pct;
    }
    if let Some(status) = fields.get("status") {
        response.status = status.clone();
    }
    if let Some(valid) = fields
        .get("valid_rows_inserted")
        .and_then(|val| val.parse::<i64>().ok())
    {
        response.valid_rows_inserted = valid;
    }
    if let Some(invalid) = fields
        .get("invalid_rows_skipped")
        .and_then(|val| val.parse::<i64>().ok())
    {
        response.invalid_rows_skipped = invalid;
    }
    if let Some(available) = fields.get("error_report_available") {
        response.error_report_available = available == "true";
    }
    if let Some(reason) = fields.get("error_reason") {
        response.error_message = Some(reason.clone());
    }

    response
}
