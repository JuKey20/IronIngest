use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use rayon::prelude::*;

use crate::support::ingest::{ErrorReportRow, ExecutionPolicy, IngestError, Result};

use super::{RawChunk, RawRow};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Integer,
    Float,
    String,
    Boolean,
    Date,
    Datetime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSpec {
    pub name: String,
    pub data_type: ColumnType,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TypedValue {
    Null,
    Integer(i64),
    Float(f64),
    Text(String),
    Boolean(bool),
    Date(NaiveDate),
    Datetime(DateTime<Utc>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ValidatedRow {
    pub row_number: u64,
    pub values: Vec<TypedValue>,
}

#[derive(Debug, Clone)]
pub struct ValidatedChunk {
    pub columns: Arc<[ColumnSpec]>,
    pub valid_rows: Vec<ValidatedRow>,
    pub errors: Vec<ErrorReportRow>,
    pub total_rows: u64,
}

#[derive(Debug, Clone)]
struct BoundColumn {
    source_index: usize,
    spec: ColumnSpec,
}

pub async fn validate_chunk_async(
    chunk: RawChunk,
    column_mapping: BTreeMap<String, String>,
    table_schema: HashMap<String, ColumnSpec>,
    table_name: String,
    policy: ExecutionPolicy,
) -> Result<ValidatedChunk> {
    tokio::task::spawn_blocking(move || validate_chunk(&chunk, &column_mapping, &table_schema, &table_name, &policy))
        .await
        .map_err(|err| IngestError::CorruptFile(format!("validation worker panicked: {err}")))?
}

pub fn validate_chunk(
    chunk: &RawChunk,
    column_mapping: &BTreeMap<String, String>,
    table_schema: &HashMap<String, ColumnSpec>,
    table_name: &str,
    policy: &ExecutionPolicy,
) -> Result<ValidatedChunk> {
    let bound_columns = bind_columns(&chunk.headers, column_mapping, table_schema, table_name)?;
    let target_specs: Arc<[ColumnSpec]> =
        Arc::from(bound_columns.iter().map(|col| col.spec.clone()).collect::<Vec<_>>());

    let results: Vec<std::result::Result<ValidatedRow, ErrorReportRow>> = chunk
        .rows
        .par_iter()
        .map(|row| validate_row(row, &bound_columns))
        .collect();

    let total_rows = chunk.rows.len() as u64;
    let mut valid_rows = Vec::with_capacity(chunk.rows.len());
    let mut errors = Vec::new();

    for outcome in results {
        match outcome {
            Ok(row) => valid_rows.push(row),
            Err(err_row) => {
                if policy.strict_mode {
                    return Err(IngestError::StrictModeViolation {
                        row_number: err_row.row_number,
                        field: err_row.failed_field,
                        reason: err_row.error_reason,
                    });
                }
                errors.push(err_row);
            }
        }
    }

    Ok(ValidatedChunk {
        columns: target_specs,
        valid_rows,
        errors,
        total_rows,
    })
}

pub fn check_error_threshold(total_rows_read: u64, total_invalid_rows: u64, max_error_percent: f64) -> Result<()> {
    if total_rows_read == 0 || total_invalid_rows == 0 {
        return Ok(());
    }

    let error_percent = (total_invalid_rows as f64 / total_rows_read as f64) * 100.0;
    if error_percent > max_error_percent {
        return Err(IngestError::ThresholdExceeded {
            error_percent,
            max_percent: max_error_percent,
        });
    }

    Ok(())
}

fn bind_columns(
    headers: &[String],
    column_mapping: &BTreeMap<String, String>,
    table_schema: &HashMap<String, ColumnSpec>,
    table_name: &str,
) -> Result<Vec<BoundColumn>> {
    let header_positions: HashMap<&str, usize> = headers
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.as_str(), idx))
        .collect();

    let mut bound = Vec::with_capacity(column_mapping.len());

    for (source_header, target_column) in column_mapping {
        let source_index =
            *header_positions
                .get(source_header.as_str())
                .ok_or_else(|| IngestError::SchemaMismatch {
                    table: table_name.to_owned(),
                    reason: format!("mapped source header '{source_header}' not found in input file"),
                })?;

        let spec = table_schema
            .get(target_column.as_str())
            .ok_or_else(|| IngestError::SchemaMismatch {
                table: table_name.to_owned(),
                reason: format!("target column '{target_column}' does not exist in table '{table_name}'"),
            })?
            .clone();

        bound.push(BoundColumn { source_index, spec });
    }

    Ok(bound)
}

fn validate_row(row: &RawRow, bound_columns: &[BoundColumn]) -> std::result::Result<ValidatedRow, ErrorReportRow> {
    let mut values = Vec::with_capacity(bound_columns.len());

    for col in bound_columns {
        let raw = row.fields.get(col.source_index).map(String::as_str).unwrap_or("");
        let sanitized = sanitize_field(raw);

        if sanitized.is_empty() {
            if col.spec.nullable {
                values.push(TypedValue::Null);
                continue;
            }
            return Err(ErrorReportRow {
                row_number: row.row_number,
                failed_field: col.spec.name.clone(),
                raw_value: raw.to_owned(),
                error_reason: "Required non-null value is empty".into(),
            });
        }

        let parsed = parse_typed_value(&sanitized, col.spec.data_type).map_err(|reason| ErrorReportRow {
            row_number: row.row_number,
            failed_field: col.spec.name.clone(),
            raw_value: raw.to_owned(),
            error_reason: reason,
        })?;

        values.push(parsed);
    }

    Ok(ValidatedRow {
        row_number: row.row_number,
        values,
    })
}

pub fn sanitize_field(raw: &str) -> String {
    if raw.contains('\0') {
        raw.replace('\0', "").trim().to_owned()
    } else {
        raw.trim().to_owned()
    }
}

fn parse_typed_value(value: &str, data_type: ColumnType) -> std::result::Result<TypedValue, String> {
    match data_type {
        ColumnType::String => Ok(TypedValue::Text(value.to_owned())),
        ColumnType::Integer => value
            .parse::<i64>()
            .map(TypedValue::Integer)
            .map_err(|_| "Invalid numeric format for integer".into()),
        ColumnType::Float => {
            let parsed = value
                .parse::<f64>()
                .map_err(|_| "Invalid numeric format for floating point".to_owned())?;
            if !parsed.is_finite() {
                return Err("Invalid numeric format for floating point".into());
            }
            Ok(TypedValue::Float(parsed))
        }
        ColumnType::Boolean => match value.to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "t" | "y" => Ok(TypedValue::Boolean(true)),
            "false" | "0" | "no" | "f" | "n" => Ok(TypedValue::Boolean(false)),
            _ => Err("Invalid boolean value".into()),
        },
        ColumnType::Date => NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .map(TypedValue::Date)
            .map_err(|_| "Invalid calendar date".into()),
        ColumnType::Datetime => parse_iso_datetime(value)
            .map(TypedValue::Datetime)
            .ok_or_else(|| "Invalid ISO-8601 datetime".into()),
    }
}

fn parse_iso_datetime(value: &str) -> Option<DateTime<Utc>> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(value) {
        return Some(dt.with_timezone(&Utc));
    }

    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(value, format) {
            return Some(naive.and_utc());
        }
    }

    None
}
