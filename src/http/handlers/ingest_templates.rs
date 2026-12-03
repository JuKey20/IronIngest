use std::collections::BTreeMap;

use laravel::auth::Auth;
use laravel::model::create;
use laravel::prelude::*;

use crate::models::{IngestTemplate, IngestTemplatePolicy, User};
use crate::services::ingest::validate_sql_identifier;

#[laravel::input]
#[validate(anyone)]
pub struct StoreIngestTemplate {
    #[validate(required, max_length(100))]
    pub name: String,

    #[validate(required, max_length(64))]
    pub organization_id: String,

    #[validate(required, max_length(63))]
    pub target_table: String,

    #[validate(required)]
    pub file_format: String,

    #[validate(max_length(1))]
    pub delimiter: Option<String>,

    pub sheet_name: Option<String>,

    #[validate(required)]
    pub conflict_resolution: String,

    pub conflict_columns: Option<String>,

    #[validate(required)]
    pub column_mapping_json: String,

    pub batch_size: Option<i64>,
    pub strict_mode: Option<bool>,
    pub max_error_threshold_percent: Option<f64>,
}

pub async fn store(auth: Auth<User>, Valid(form): Valid<StoreIngestTemplate>) -> laravel::Result<Redirect> {
    validate_sql_identifier(form.target_table.trim()).map_err(|_| laravel::abort(422))?;

    let mapping: BTreeMap<String, String> =
        serde_json::from_str(&form.column_mapping_json).map_err(|_| laravel::abort(422))?;
    if mapping.is_empty() {
        return Err(laravel::abort(422));
    }

    let pretty_mapping = serde_json::to_string_pretty(&mapping).unwrap_or_else(|_| form.column_mapping_json.clone());
    let user_id = auth.user().await?.map(|user| user.id);

    create!(IngestTemplate {
        user_id,
        name: form.name.trim().to_owned(),
        organization_id: form.organization_id.trim().to_owned(),
        target_table: form.target_table.trim().to_owned(),
        file_format: form.file_format.to_ascii_uppercase(),
        delimiter: form
            .delimiter
            .as_deref()
            .filter(|value| !value.is_empty())
            .unwrap_or(",")
            .to_owned(),
        sheet_name: form.sheet_name.filter(|value| !value.trim().is_empty()),
        conflict_resolution: form.conflict_resolution.to_ascii_uppercase(),
        conflict_columns: form.conflict_columns.filter(|value| !value.trim().is_empty()),
        column_mapping_json: pretty_mapping,
        batch_size: form.batch_size.filter(|&val| val > 0).unwrap_or(5000),
        strict_mode: form.strict_mode.unwrap_or(false),
        max_error_threshold_percent: form.max_error_threshold_percent.unwrap_or(10.0).clamp(0.0, 100.0),
    })
    .await?;

    Ok(Redirect::back())
}

pub async fn destroy(auth: Auth<User>, ingest_template: IngestTemplate) -> laravel::Result<Redirect> {
    if let Some(user) = auth.user().await?
        && !IngestTemplatePolicy::delete(&user, &ingest_template)
    {
        return Err(laravel::abort(404));
    }

    ingest_template.delete().await?;

    Ok(Redirect::back())
}
