use std::io::ErrorKind;
use std::path::PathBuf;
use std::pin::Pin;

use aws_config::BehaviorVersion;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Region;
use tempfile::NamedTempFile;
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncWriteExt, BufReader};

use crate::config::ingest::Ingest;
use crate::support::ingest::{IngestError, JobSource, Result, StorageType};

const MIN_IO_BUFFER_BYTES: usize = 64 * 1024;
const MAX_IO_BUFFER_BYTES: usize = 32 * 1024 * 1024;

pub type ByteStreamReader = Pin<Box<dyn AsyncRead + Send + Unpin>>;

#[derive(Debug, Clone)]
pub struct StorageFetcher {
    io_buffer_bytes: usize,
    default_endpoint: Option<String>,
    force_path_style: bool,
}

impl StorageFetcher {
    pub fn from_config(config: &Ingest) -> Self {
        Self::new(
            config.io_buffer_bytes,
            config.aws_endpoint_url.clone(),
            config.aws_s3_force_path_style,
        )
    }

    pub fn new(io_buffer_bytes: usize, default_endpoint: Option<String>, force_path_style: bool) -> Self {
        Self {
            io_buffer_bytes: io_buffer_bytes.clamp(MIN_IO_BUFFER_BYTES, MAX_IO_BUFFER_BYTES),
            default_endpoint,
            force_path_style,
        }
    }

    pub fn io_buffer_bytes(&self) -> usize {
        self.io_buffer_bytes
    }

    pub async fn open_stream(&self, source: &JobSource) -> Result<BufReader<ByteStreamReader>> {
        match source.storage_type {
            StorageType::File => self.open_local_stream(&source.key).await,
            StorageType::S3 | StorageType::Minio => self.open_object_stream(source).await,
        }
    }

    pub async fn resolve_seekable_file(&self, source: &JobSource) -> Result<SeekableInput> {
        if source.storage_type == StorageType::File {
            let path = normalize_local_path(&source.key)?;
            if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
                return Err(IngestError::SourceNotFound(path.display().to_string()));
            }
            return Ok(SeekableInput::LocalPath(path));
        }

        // Calamine requires Seek; spooling S3/MinIO streams to an unlinked temp file keeps RSS bounded...
        let mut stream = self.open_object_stream(source).await?;
        let temp_file = NamedTempFile::new().map_err(|err| IngestError::TransientStorage(err.to_string()))?;
        let std_file = temp_file
            .reopen()
            .map_err(|err| IngestError::TransientStorage(err.to_string()))?;
        let mut async_file = File::from_std(std_file);

        tokio::io::copy_buf(&mut stream, &mut async_file)
            .await
            .map_err(|err| IngestError::TransientStorage(err.to_string()))?;
        async_file
            .flush()
            .await
            .map_err(|err| IngestError::TransientStorage(err.to_string()))?;

        Ok(SeekableInput::TempFile(temp_file))
    }

    async fn open_local_stream(&self, key: &str) -> Result<BufReader<ByteStreamReader>> {
        let path = normalize_local_path(key)?;

        let file = File::open(&path).await.map_err(|err| match err.kind() {
            ErrorKind::NotFound => IngestError::SourceNotFound(path.display().to_string()),
            ErrorKind::PermissionDenied => {
                IngestError::InvalidSource(format!("permission denied reading '{}'", path.display()))
            }
            _ => IngestError::TransientStorage(err.to_string()),
        })?;

        let reader: ByteStreamReader = Box::pin(file);
        Ok(BufReader::with_capacity(self.io_buffer_bytes, reader))
    }

    async fn open_object_stream(&self, source: &JobSource) -> Result<BufReader<ByteStreamReader>> {
        let bucket = source
            .bucket
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| IngestError::InvalidSource("object storage source requires a non-empty bucket".into()))?;

        let key = source.key.trim_start_matches('/');
        if key.is_empty() {
            return Err(IngestError::InvalidSource(
                "object storage source requires a non-empty key".into(),
            ));
        }

        let client = self.build_s3_client(source).await;
        let output = client
            .get_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await
            .map_err(|err| {
                let service_err = err.into_service_error();
                if service_err.is_no_such_key() {
                    IngestError::SourceNotFound(source.uri())
                } else {
                    IngestError::TransientStorage(service_err.to_string())
                }
            })?;

        let reader: ByteStreamReader = Box::pin(output.body.into_async_read());
        Ok(BufReader::with_capacity(self.io_buffer_bytes, reader))
    }

    async fn build_s3_client(&self, source: &JobSource) -> Client {
        let mut loader = aws_config::defaults(BehaviorVersion::latest());
        if let Some(region) = source.region.as_deref().filter(|value| !value.is_empty()) {
            loader = loader.region(Region::new(region.to_owned()));
        }
        let sdk_config = loader.load().await;

        let mut builder = aws_sdk_s3::config::Builder::from(&sdk_config);
        let endpoint = source
            .endpoint
            .as_deref()
            .filter(|value| !value.is_empty())
            .or(self.default_endpoint.as_deref());

        if let Some(endpoint) = endpoint {
            let url = if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
                endpoint.to_owned()
            } else {
                format!("https://{endpoint}")
            };
            builder = builder.endpoint_url(url);
        }

        if self.force_path_style || source.storage_type == StorageType::Minio {
            builder = builder.force_path_style(true);
        }

        Client::from_conf(builder.build())
    }
}

#[derive(Debug)]
pub enum SeekableInput {
    LocalPath(PathBuf),
    TempFile(NamedTempFile),
}

impl SeekableInput {
    pub fn path(&self) -> &std::path::Path {
        match self {
            Self::LocalPath(path) => path.as_path(),
            Self::TempFile(file) => file.path(),
        }
    }
}

pub fn parse_storage_uri(uri: &str) -> Result<JobSource> {
    if let Some(rest) = uri.strip_prefix("s3://") {
        return parse_bucket_key(StorageType::S3, rest);
    }

    if let Some(rest) = uri.strip_prefix("minio://") {
        return parse_bucket_key(StorageType::Minio, rest);
    }

    if let Some(path) = uri.strip_prefix("file://") {
        if path.trim().is_empty() {
            return Err(IngestError::InvalidSource("file:// URI cannot be empty".into()));
        }
        return Ok(JobSource {
            storage_type: StorageType::File,
            endpoint: None,
            bucket: None,
            key: path.to_owned(),
            region: None,
        });
    }

    Err(IngestError::InvalidSource(format!(
        "unsupported storage URI scheme in '{uri}'; expected s3://, minio://, or file://"
    )))
}

fn parse_bucket_key(storage_type: StorageType, rest: &str) -> Result<JobSource> {
    let (bucket, key) = rest
        .split_once('/')
        .ok_or_else(|| IngestError::InvalidSource(format!("URI missing object key: '{rest}'")))?;

    if bucket.trim().is_empty() || key.trim().is_empty() {
        return Err(IngestError::InvalidSource(format!(
            "URI requires non-empty bucket and key: '{rest}'"
        )));
    }

    Ok(JobSource {
        storage_type,
        endpoint: None,
        bucket: Some(bucket.to_owned()),
        key: key.to_owned(),
        region: None,
    })
}

fn normalize_local_path(key: &str) -> Result<PathBuf> {
    let stripped = key.strip_prefix("file://").unwrap_or(key).trim();
    if stripped.is_empty() {
        return Err(IngestError::InvalidSource("local file path cannot be empty".into()));
    }

    Ok(PathBuf::from(stripped))
}
