#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{BufWriter, Write};

use app::services::ingest::{ColumnSpec, ColumnType};
use app::support::ingest::{
    ConflictResolution, ExecutionPolicy, FileFormat, FileSpec, IngestionJob, JobDestination, JobSource, StorageType,
};
use tempfile::NamedTempFile;

pub fn shipment_schema() -> HashMap<String, ColumnSpec> {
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
            "status".into(),
            ColumnSpec {
                name: "status".into(),
                data_type: ColumnType::String,
                nullable: false,
            },
        ),
    ])
}

pub fn generate_csv_fixture(total_rows: usize, invalid_every: usize) -> (NamedTempFile, u64, u64) {
    let temp = NamedTempFile::with_suffix(".csv").expect("should create temp csv");
    let mut writer = BufWriter::new(temp.reopen().expect("should reopen temp csv"));
    writeln!(writer, "No Resi,Tanggal,Berat KG,Status").expect("should write header");

    let mut valid_count = 0u64;
    let mut invalid_count = 0u64;

    for idx in 1..=total_rows {
        if invalid_every > 0 && idx % invalid_every == 0 {
            invalid_count += 1;
            if idx % (invalid_every * 2) == 0 {
                writeln!(writer, "RESI-{idx:07},2026-02-30,12.5,IN_TRANSIT").expect("write bad date");
            } else {
                writeln!(writer, "RESI-{idx:07},2026-12-03,NaN,IN_TRANSIT").expect("write bad float");
            }
        } else {
            valid_count += 1;
            writeln!(writer, "RESI-{idx:07},2026-12-03,{}.5,DELIVERED", (idx % 50) + 1).expect("write valid row");
        }
    }

    writer.flush().expect("flush fixture");
    (temp, valid_count, invalid_count)
}

pub fn build_local_csv_job(
    job_id: &str,
    path: &std::path::Path,
    table_name: &str,
    conflict: ConflictResolution,
) -> IngestionJob {
    IngestionJob {
        job_id: job_id.to_owned(),
        organization_id: "org_integration".into(),
        source: JobSource {
            storage_type: StorageType::File,
            endpoint: None,
            bucket: None,
            key: path.display().to_string(),
            region: None,
        },
        file_spec: FileSpec {
            format: FileFormat::Csv,
            delimiter: ",".into(),
            has_header: true,
            sheet_name: None,
        },
        destination: JobDestination {
            table_name: table_name.to_owned(),
            conflict_resolution: conflict,
            conflict_columns: if conflict == ConflictResolution::Upsert {
                vec!["tracking_number".into()]
            } else {
                Vec::new()
            },
            column_mapping: BTreeMap::from([
                ("No Resi".into(), "tracking_number".into()),
                ("Tanggal".into(), "shipment_date".into()),
                ("Berat KG".into(), "weight_kg".into()),
                ("Status".into(), "status".into()),
            ]),
        },
        execution_policy: ExecutionPolicy {
            batch_size: 5000,
            strict_mode: false,
            max_error_threshold_percent: 10.0,
        },
        notification: None,
    }
}
