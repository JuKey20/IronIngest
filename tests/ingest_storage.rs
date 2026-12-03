use std::io::Write;

use app::services::ingest::{StorageFetcher, parse_storage_uri};
use app::support::ingest::{IngestError, JobSource, StorageType};
use tempfile::NamedTempFile;
use tokio::io::AsyncReadExt;

#[test]
fn parses_supported_storage_uris() {
    let s3 = parse_storage_uri("s3://company-lake/incoming/shipments.csv").unwrap();
    assert_eq!(s3.storage_type, StorageType::S3);
    assert_eq!(s3.bucket.as_deref(), Some("company-lake"));
    assert_eq!(s3.key, "incoming/shipments.csv");

    let minio = parse_storage_uri("minio://local-bucket/data/file.xlsx").unwrap();
    assert_eq!(minio.storage_type, StorageType::Minio);
    assert_eq!(minio.bucket.as_deref(), Some("local-bucket"));
    assert_eq!(minio.key, "data/file.xlsx");

    let file = parse_storage_uri("file:///tmp/shipments.csv").unwrap();
    assert_eq!(file.storage_type, StorageType::File);
    assert_eq!(file.key, "/tmp/shipments.csv");
}

#[test]
fn rejects_invalid_storage_uris() {
    assert!(parse_storage_uri("http://example.com/file.csv").is_err());
    assert!(parse_storage_uri("s3://only-bucket").is_err());
    assert!(parse_storage_uri("minio:///missing-bucket").is_err());
    assert!(parse_storage_uri("file://").is_err());
}

#[tokio::test]
async fn streams_local_file_with_bounded_buffer() {
    let mut temp = NamedTempFile::new().unwrap();
    writeln!(temp, "col_a,col_b\n1,alpha\n2,beta").unwrap();

    let fetcher = StorageFetcher::new(8 * 1024 * 1024, None, false);
    assert_eq!(fetcher.io_buffer_bytes(), 8 * 1024 * 1024);

    let source = JobSource {
        storage_type: StorageType::File,
        endpoint: None,
        bucket: None,
        key: format!("file://{}", temp.path().display()),
        region: None,
    };

    let mut reader = fetcher.open_stream(&source).await.unwrap();
    let mut content = String::new();
    reader.read_to_string(&mut content).await.unwrap();

    assert_eq!(content, "col_a,col_b\n1,alpha\n2,beta\n");
}

#[tokio::test]
async fn returns_source_not_found_for_missing_local_file() {
    let fetcher = StorageFetcher::new(1024 * 1024, None, false);
    let source = JobSource {
        storage_type: StorageType::File,
        endpoint: None,
        bucket: None,
        key: "/tmp/ironingest_definitely_missing_file_99999.csv".into(),
        region: None,
    };

    let err = fetcher
        .open_stream(&source)
        .await
        .err()
        .expect("missing local file should return error");
    assert!(matches!(err, IngestError::SourceNotFound(_)));
    assert!(err.is_fatal());
}
