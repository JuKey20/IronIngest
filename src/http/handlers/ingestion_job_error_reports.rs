use laravel::auth::Auth;
use laravel::http::File;

use crate::models::{IngestJob, IngestJobPolicy, User};

pub async fn show(auth: Auth<User>, job: IngestJob) -> laravel::Result<File> {
    if let Some(user) = auth.user().await?
        && !IngestJobPolicy::view(&user, &job)
    {
        return Err(laravel::abort(404));
    }

    let report_path = job
        .error_report_path
        .as_deref()
        .map(|path| path.strip_prefix("file://").unwrap_or(path))
        .filter(|path| !path.trim().is_empty())
        .ok_or_else(|| laravel::abort(404))?;

    Ok(File::download(report_path).name(format!("errors_{}.csv", job.job_id)))
}
