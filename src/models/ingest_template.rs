use laravel::auth::policy;
use laravel::model::{Faker, IntoCreate, create, factory, model};
use laravel::time::Timestamp;

use crate::models::User;

#[model]
pub struct IngestTemplate {
    pub id: i64,
    pub user_id: Option<i64>,
    pub name: String,
    #[default]
    pub organization_id: String,
    pub target_table: String,
    #[default]
    pub file_format: String,
    #[default]
    pub delimiter: String,
    pub sheet_name: Option<String>,
    #[default]
    pub conflict_resolution: String,
    pub conflict_columns: Option<String>,
    pub column_mapping_json: String,
    #[default]
    pub batch_size: i64,
    #[default]
    pub strict_mode: bool,
    #[default]
    pub max_error_threshold_percent: f64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

pub struct IngestTemplatePolicy;

#[policy]
impl IngestTemplatePolicy {
    pub fn delete(user: &User, template: &IngestTemplate) -> bool {
        template.user_id.is_none() || template.user_id == Some(user.id)
    }
}

#[factory(IngestTemplate)]
pub struct IngestTemplateFactory;

impl IngestTemplateFactory {
    fn definition(fake: &mut Faker) -> impl IntoCreate<IngestTemplate> {
        create!(IngestTemplate {
            user_id: None::<i64>,
            name: format!("Template {}", fake.number::<u32>(1..9999)),
            target_table: "logistics_shipment_logs".to_owned(),
            column_mapping_json: r#"{"No Resi":"tracking_number"}"#.to_owned(),
        })
    }
}
