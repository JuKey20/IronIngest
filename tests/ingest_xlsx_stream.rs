use app::services::ingest::{StorageFetcher, parse_xlsx_chunks, spawn_xlsx_chunk_stream};
use app::support::ingest::{FileFormat, FileSpec, IngestError, JobSource, StorageType};
use rust_xlsxwriter::Workbook;
use tempfile::NamedTempFile;

fn xlsx_spec(sheet_name: Option<&str>, has_header: bool) -> FileSpec {
    FileSpec {
        format: FileFormat::Xlsx,
        delimiter: ",".into(),
        has_header,
        sheet_name: sheet_name.map(str::to_owned),
    }
}

fn write_sample_workbook() -> NamedTempFile {
    let temp = NamedTempFile::with_suffix(".xlsx").unwrap();
    let mut workbook = Workbook::new();

    let sheet1 = workbook.add_worksheet();
    sheet1.set_name("Shipments").unwrap();
    sheet1.write_string(0, 0, "No Resi").unwrap();
    sheet1.write_string(0, 1, "Berat KG").unwrap();
    sheet1.write_string(0, 2, "Aktif").unwrap();

    for idx in 1..=7u32 {
        sheet1.write_string(idx, 0, format!("RESI-{idx:03}")).unwrap();
        sheet1.write_number(idx, 1, f64::from(idx) + 0.5).unwrap();
        sheet1.write_boolean(idx, 2, idx % 2 == 0).unwrap();
    }

    let sheet2 = workbook.add_worksheet();
    sheet2.set_name("Audit").unwrap();
    sheet2.write_string(0, 0, "Code").unwrap();
    sheet2.write_string(0, 1, "Note").unwrap();
    sheet2.write_string(1, 0, "AUD-1").unwrap();
    sheet2.write_string(1, 1, "Verified").unwrap();

    workbook.save(temp.path()).unwrap();
    temp
}

#[test]
fn streams_default_active_sheet_into_chunks() {
    let temp = write_sample_workbook();
    let mut chunks = Vec::new();

    parse_xlsx_chunks(temp.path(), &xlsx_spec(None, true), 3, |chunk| {
        chunks.push(chunk);
        true
    })
    .unwrap();

    assert_eq!(chunks.len(), 3);
    assert_eq!(chunks[0].headers.as_ref(), &["No Resi", "Berat KG", "Aktif"]);
    assert_eq!(chunks[0].rows.len(), 3);
    assert_eq!(chunks[1].rows.len(), 3);
    assert_eq!(chunks[2].rows.len(), 1);
    assert_eq!(chunks[0].rows[0].row_number, 2);
    assert_eq!(chunks[0].rows[0].fields, vec!["RESI-001", "1.5", "false"]);
    assert_eq!(chunks[0].rows[1].fields, vec!["RESI-002", "2.5", "true"]);
}

#[test]
fn reads_explicit_named_sheet_and_rejects_missing_sheet() {
    let temp = write_sample_workbook();
    let mut chunks = Vec::new();

    parse_xlsx_chunks(temp.path(), &xlsx_spec(Some("Audit"), true), 10, |chunk| {
        chunks.push(chunk);
        true
    })
    .unwrap();

    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].headers.as_ref(), &["Code", "Note"]);
    assert_eq!(chunks[0].rows[0].fields, vec!["AUD-1", "Verified"]);

    let err = parse_xlsx_chunks(temp.path(), &xlsx_spec(Some("MissingSheet"), true), 10, |_| true).unwrap_err();
    assert!(matches!(err, IngestError::CorruptFile(_)));
    assert!(err.is_fatal());
}

#[tokio::test]
async fn spawns_async_xlsx_chunk_stream_from_storage_fetcher() {
    let temp = write_sample_workbook();
    let fetcher = StorageFetcher::new(64 * 1024, None, false);
    let source = JobSource {
        storage_type: StorageType::File,
        endpoint: None,
        bucket: None,
        key: temp.path().display().to_string(),
        region: None,
    };

    let seekable = fetcher.resolve_seekable_file(&source).await.unwrap();
    let mut rx = spawn_xlsx_chunk_stream(seekable, xlsx_spec(None, true), 4, 2);

    let mut chunk_sizes = Vec::new();
    while let Some(chunk) = rx.recv().await {
        chunk_sizes.push(chunk.unwrap().rows.len());
    }

    assert_eq!(chunk_sizes, vec![4, 3]);
}
