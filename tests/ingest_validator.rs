use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use app::services::ingest::{
    ColumnSpec, ColumnType, ErrorCollector, RawChunk, RawRow, TypedValue, check_error_threshold, sanitize_field,
    validate_chunk, validate_chunk_async,
};
use app::support::ingest::{ExecutionPolicy, IngestError};
use sha2::{Digest, Sha256};

fn sample_schema() -> HashMap<String, ColumnSpec> {
    HashMap::from([
        (
            "tracking_number".into(),
            ColumnSpec {
                name: "tracking_number".into(),
                data_type: ColumnType::String,
                nullable: false,
            },
        ),
        (
            "shipment_date".into(),
            ColumnSpec {
                name: "shipment_date".into(),
                data_type: ColumnType::Date,
                nullable: false,
            },
        ),
        (
            "weight_kg".into(),
            ColumnSpec {
                name: "weight_kg".into(),
                data_type: ColumnType::Float,
                nullable: false,
            },
        ),
        (
            "quantity".into(),
            ColumnSpec {
                name: "quantity".into(),
                data_type: ColumnType::Integer,
                nullable: false,
            },
        ),
        (
            "is_fragile".into(),
            ColumnSpec {
                name: "is_fragile".into(),
                data_type: ColumnType::Boolean,
                nullable: true,
            },
        ),
        (
            "created_at".into(),
            ColumnSpec {
                name: "created_at".into(),
                data_type: ColumnType::Datetime,
                nullable: true,
            },
        ),
    ])
}

fn sample_mapping() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("No Resi".into(), "tracking_number".into()),
        ("Tanggal".into(), "shipment_date".into()),
        ("Berat KG".into(), "weight_kg".into()),
        ("Qty".into(), "quantity".into()),
        ("Fragile".into(), "is_fragile".into()),
        ("Created At".into(), "created_at".into()),
    ])
}

fn sample_headers() -> Arc<[String]> {
    Arc::from(
        ["No Resi", "Tanggal", "Berat KG", "Qty", "Fragile", "Created At"]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>(),
    )
}

#[test]
fn sanitizes_whitespace_and_null_bytes() {
    assert_eq!(sanitize_field("  RESI\0-001 \t "), "RESI-001");
    assert_eq!(sanitize_field("\0\0"), "");
}

#[test]
fn validates_all_six_types_and_collects_non_fatal_errors() {
    let chunk = RawChunk {
        headers: sample_headers(),
        rows: vec![
            RawRow {
                row_number: 2,
                fields: vec![
                    "  RESI\0-001 ".into(),
                    "2026-12-02".into(),
                    "12.5".into(),
                    "4".into(),
                    "yes".into(),
                    "2026-12-02T13:30:00Z".into(),
                ],
            },
            RawRow {
                row_number: 3,
                fields: vec![
                    "RESI-002".into(),
                    "2026-12-03".into(),
                    "3.25".into(),
                    "1".into(),
                    "".into(),
                    "".into(),
                ],
            },
            RawRow {
                row_number: 1042,
                fields: vec![
                    "RESI-003".into(),
                    "2026-12-03".into(),
                    "NaN".into(),
                    "2".into(),
                    "false".into(),
                    "".into(),
                ],
            },
            RawRow {
                row_number: 5021,
                fields: vec![
                    "RESI-004".into(),
                    "2026-02-30".into(),
                    "4.0".into(),
                    "2".into(),
                    "true".into(),
                    "".into(),
                ],
            },
        ],
    };

    let result = validate_chunk(
        &chunk,
        &sample_mapping(),
        &sample_schema(),
        "logistics_shipment_logs",
        &ExecutionPolicy::default(),
    )
    .unwrap();

    assert_eq!(result.total_rows, 4);
    assert_eq!(result.valid_rows.len(), 2);
    assert_eq!(result.errors.len(), 2);

    assert_eq!(result.errors[0].row_number, 1042);
    assert_eq!(result.errors[0].failed_field, "weight_kg");
    assert_eq!(result.errors[0].raw_value, "NaN");

    assert_eq!(result.errors[1].row_number, 5021);
    assert_eq!(result.errors[1].failed_field, "shipment_date");
    assert_eq!(result.errors[1].raw_value, "2026-02-30");

    // BTreeMap sorts source headers alphabetically: Berat KG, Created At, Fragile, No Resi, Qty, Tanggal.
    assert_eq!(result.valid_rows[0].values[3], TypedValue::Text("RESI-001".into()));
    assert_eq!(result.valid_rows[1].values[1], TypedValue::Null);
    assert_eq!(result.valid_rows[1].values[2], TypedValue::Null);
}

#[test]
fn strict_mode_aborts_on_first_invalid_row() {
    let chunk = RawChunk {
        headers: sample_headers(),
        rows: vec![RawRow {
            row_number: 7,
            fields: vec![
                "RESI-007".into(),
                "2026-12-02".into(),
                "inf".into(),
                "1".into(),
                "true".into(),
                "".into(),
            ],
        }],
    };

    let policy = ExecutionPolicy {
        strict_mode: true,
        ..ExecutionPolicy::default()
    };

    let err = validate_chunk(
        &chunk,
        &sample_mapping(),
        &sample_schema(),
        "logistics_shipment_logs",
        &policy,
    )
    .unwrap_err();

    assert!(matches!(
        err,
        IngestError::StrictModeViolation {
            row_number: 7,
            ref field,
            ..
        } if field == "weight_kg"
    ));
    assert!(err.is_policy_violation());
}

#[test]
fn enforces_max_error_threshold_percent() {
    assert!(check_error_threshold(100, 10, 10.0).is_ok());

    let err = check_error_threshold(100, 11, 10.0).unwrap_err();
    assert!(matches!(err, IngestError::ThresholdExceeded { .. }));
    assert!(err.is_policy_violation());
}

#[test]
fn error_collector_streams_prd_csv_and_computes_sha256() {
    let empty_collector = ErrorCollector::new();
    assert!(empty_collector.is_empty());
    assert!(empty_collector.finish().unwrap().is_none());

    let mut collector = ErrorCollector::new();
    collector
        .push(&app::support::ingest::ErrorReportRow {
            row_number: 1042,
            failed_field: "weight_kg".into(),
            raw_value: "NaN".into(),
            error_reason: "Invalid numeric format for floating point".into(),
        })
        .unwrap();
    collector
        .push(&app::support::ingest::ErrorReportRow {
            row_number: 5021,
            failed_field: "shipment_date".into(),
            raw_value: "2026-02-30".into(),
            error_reason: "Invalid calendar date".into(),
        })
        .unwrap();

    let artifact = collector.finish().unwrap().expect("artifact should be produced");
    assert_eq!(artifact.error_count, 2);

    let bytes = std::fs::read(artifact.file.path()).unwrap();
    let expected_hash = hex::encode(Sha256::digest(&bytes));
    assert_eq!(artifact.checksum_sha256, expected_hash);

    let content = String::from_utf8(bytes).unwrap();
    let lines: Vec<&str> = content.lines().collect();
    assert_eq!(lines[0], "row_number,failed_field,raw_value,error_reason");
    assert_eq!(lines[1], "1042,weight_kg,NaN,Invalid numeric format for floating point");
    assert_eq!(lines[2], "5021,shipment_date,2026-02-30,Invalid calendar date");
}

#[tokio::test]
async fn async_validator_offloads_rayon_work_cleanly() {
    let chunk = RawChunk {
        headers: sample_headers(),
        rows: (1..=50u64)
            .map(|idx| RawRow {
                row_number: idx + 1,
                fields: vec![
                    format!("RESI-{idx:04}"),
                    "2026-12-03".into(),
                    format!("{idx}.25"),
                    idx.to_string(),
                    "true".into(),
                    "2026-12-03T07:00:00Z".into(),
                ],
            })
            .collect(),
    };

    let validated = validate_chunk_async(
        chunk,
        sample_mapping(),
        sample_schema(),
        "logistics_shipment_logs".into(),
        ExecutionPolicy::default(),
    )
    .await
    .unwrap();

    assert_eq!(validated.valid_rows.len(), 50);
    assert!(validated.errors.is_empty());
}
