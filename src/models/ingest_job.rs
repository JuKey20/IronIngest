use laravel::auth::policy;
use laravel::model::{Faker, IntoCreate, create, factory, model};
use laravel::time::Timestamp;

use crate::models::User;

#[model]
pub struct IngestJob {
    pub id: i64,
    pub job_id: String,
    pub user_id: Option<i64>,
    pub organization_id: String,
    pub source_filename: String,
    pub storage_path: String,
    pub file_format: String,
    #[default]
    pub delimiter: String,
    pub target_table: String,
    #[default]
    pub conflict_resolution: String,
    #[default]
    pub status: String,
    #[default]
    pub total_rows_read: i64,
    #[default]
    pub valid_rows_inserted: i64,
    #[default]
    pub invalid_rows_skipped: i64,
    pub error_report_path: Option<String>,
    pub checksum_sha256: Option<String>,
    pub error_message: Option<String>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

pub struct IngestJobPolicy;

#[policy]
impl IngestJobPolicy {
    pub fn view(user: &User, job: &IngestJob) -> bool {
        job.user_id.is_none() || job.user_id == Some(user.id)
    }
}

#[factory(IngestJob)]
pub struct IngestJobFactory;

impl IngestJobFactory {
    fn definition(fake: &mut Faker) -> impl IntoCreate<IngestJob> {
        create!(IngestJob {
            job_id: format!("01JED{}", fake.number::<u64>(1..999_999_999)),
            user_id: None::<i64>,
            organization_id: "org_default".to_owned(),
            source_filename: "shipments.csv".to_owned(),
            storage_path: "ingest/uploads/shipments.csv".to_owned(),
            file_format: "CSV".to_owned(),
            target_table: "logistics_shipment_logs".to_owned(),
        })
    }
}
