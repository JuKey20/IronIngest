use laravel::prelude::*;

use crate::http::handlers::{
    ingest_templates, ingestion_job_error_reports, ingestion_job_progress, ingestion_jobs, welcome,
};

pub fn routes(route: &mut Router) {
    route.get("/", welcome::show);

    route.get("/ingest", ingestion_jobs::index);
    route.get("/ingest/create", ingestion_jobs::create);
    route.post("/ingest", ingestion_jobs::store);
    route.post("/ingest/templates", ingest_templates::store);
    route.delete("/ingest/templates/{ingest_template}", ingest_templates::destroy);
    route.get("/ingest/{ingest_job}", ingestion_jobs::show);
    route.get("/ingest/{ingest_job}/progress", ingestion_job_progress::show);
    route.get("/ingest/{ingest_job}/error-report", ingestion_job_error_reports::show);

    route.fallback(async || laravel::abort(404));
}
