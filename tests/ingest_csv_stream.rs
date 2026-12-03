use std::io::Write;

use app::services::ingest::{StorageFetcher, parse_csv_chunks, spawn_csv_chunk_stream};
use app::support::ingest::{FileFormat, FileSpec, JobSource, StorageType};
use tempfile::NamedTempFile;

fn csv_spec(delimiter: &str, has_header: bool) -> FileSpec {
    FileSpec {
        format: FileFormat::Csv,
        delimiter: delimiter.to_owned(),
        has_header,
        sheet_name: None,
    }
}

#[test]
fn parses_comma_semicolon_pipe_and_tab_delimiters_with_quotes() {
    let cases = [
        (",", "code,name,note\nA1,\"Alpha, Inc.\",ok\nA2,\"Beta\nLine\",done\n"),
        (";", "code;name;note\nA1;\"Alpha; Inc.\";ok\nA2;Beta;done\n"),
        ("|", "code|name|note\nA1|\"Alpha| Inc.\"|ok\nA2|Beta|done\n"),
        ("\t", "code\tname\tnote\nA1\t\"Alpha\tInc.\"\tok\nA2\tBeta\tdone\n"),
    ];

    for (delimiter, payload) in cases {
        let mut chunks = Vec::new();
        parse_csv_chunks(payload.as_bytes(), &csv_spec(delimiter, true), 10, |chunk| {
            chunks.push(chunk);
            true
        })
        .unwrap();

        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].headers.as_ref(), &["code", "name", "note"]);
        assert_eq!(chunks[0].rows.len(), 2);
        assert_eq!(chunks[0].rows[0].row_number, 2);
        assert_eq!(chunks[0].rows[0].fields[0], "A1");
        assert!(chunks[0].rows[0].fields[1].contains("Alpha"));
    }
}

#[test]
fn skips_blank_lines_and_splits_into_exact_chunks() {
    let payload = "id,val\n1,a\n   ,  \n2,b\n3,c\n4,d\n5,e\n";
    let mut chunks = Vec::new();

    parse_csv_chunks(payload.as_bytes(), &csv_spec(",", true), 2, |chunk| {
        chunks.push(chunk);
        true
    })
    .unwrap();

    assert_eq!(chunks.len(), 3);
    assert_eq!(chunks[0].rows.len(), 2);
    assert_eq!(chunks[1].rows.len(), 2);
    assert_eq!(chunks[2].rows.len(), 1);
    assert_eq!(chunks[0].rows[0].row_number, 2);
    assert_eq!(chunks[0].rows[1].row_number, 4);
    assert_eq!(chunks[2].rows[0].fields, vec!["5", "e"]);
}

#[test]
fn generates_positional_headers_when_has_header_is_false() {
    let payload = "10,first\n20,second\n";
    let mut chunks = Vec::new();

    parse_csv_chunks(payload.as_bytes(), &csv_spec(",", false), 5, |chunk| {
        chunks.push(chunk);
        true
    })
    .unwrap();

    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].headers.as_ref(), &["col_0", "col_1"]);
    assert_eq!(chunks[0].rows[0].row_number, 1);
    assert_eq!(chunks[0].rows[1].row_number, 2);
}

#[tokio::test]
async fn streams_chunks_from_async_storage_without_blocking_runtime() {
    let mut temp = NamedTempFile::new().unwrap();
    writeln!(temp, "No Resi,Berat KG").unwrap();
    for idx in 1..=12 {
        writeln!(temp, "RESI-{idx:04},{idx}.5").unwrap();
    }

    let fetcher = StorageFetcher::new(64 * 1024, None, false);
    let source = JobSource {
        storage_type: StorageType::File,
        endpoint: None,
        bucket: None,
        key: temp.path().display().to_string(),
        region: None,
    };

    let reader = fetcher.open_stream(&source).await.unwrap();
    let mut rx = spawn_csv_chunk_stream(reader, csv_spec(",", true), 5, 2);

    let mut chunk_sizes = Vec::new();
    while let Some(chunk) = rx.recv().await {
        chunk_sizes.push(chunk.unwrap().rows.len());
    }

    assert_eq!(chunk_sizes, vec![5, 5, 2]);
}
