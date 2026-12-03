use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, Utc};
use sqlx::{AssertSqlSafe, PgPool, Postgres, query::Query};

use crate::support::ingest::{ConflictResolution, ErrorReportRow, IngestError, JobDestination, Result};

use super::sink::{SinkWriteResult, classify_sqlx_error, quote_identifier};
use super::validator::{ColumnSpec, ColumnType, TypedValue, ValidatedChunk, ValidatedRow};

pub fn build_unnest_upsert_sql(
    table_name: &str,
    columns: &[ColumnSpec],
    conflict_columns: &[String],
    conflict_resolution: ConflictResolution,
) -> Result<String> {
    if columns.is_empty() {
        return Err(IngestError::InvalidPayload(
            "UPSERT requires at least one target column".into(),
        ));
    }

    let quoted_table = quote_identifier(table_name)?;
    let quoted_columns = columns
        .iter()
        .map(|col| quote_identifier(&col.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");

    let unnest_params = columns
        .iter()
        .enumerate()
        .map(|(idx, col)| format!("${}::{}[]", idx + 1, pg_array_element_type(col.data_type)))
        .collect::<Vec<_>>()
        .join(", ");

    let conflict_clause = build_conflict_clause(columns, conflict_columns, conflict_resolution)?;

    Ok(format!(
        "INSERT INTO {quoted_table} ({quoted_columns}) SELECT * FROM UNNEST({unnest_params}){conflict_clause}"
    ))
}

pub fn build_single_row_sql(
    table_name: &str,
    columns: &[ColumnSpec],
    conflict_columns: &[String],
    conflict_resolution: ConflictResolution,
) -> Result<String> {
    if columns.is_empty() {
        return Err(IngestError::InvalidPayload(
            "INSERT requires at least one target column".into(),
        ));
    }

    let quoted_table = quote_identifier(table_name)?;
    let quoted_columns = columns
        .iter()
        .map(|col| quote_identifier(&col.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");

    let placeholders = (1..=columns.len())
        .map(|idx| format!("${idx}"))
        .collect::<Vec<_>>()
        .join(", ");

    let conflict_clause = build_conflict_clause(columns, conflict_columns, conflict_resolution)?;

    Ok(format!(
        "INSERT INTO {quoted_table} ({quoted_columns}) VALUES ({placeholders}){conflict_clause}"
    ))
}

pub async fn upsert_chunk(pool: &PgPool, destination: &JobDestination, chunk: &ValidatedChunk) -> Result<u64> {
    let sql = build_unnest_upsert_sql(
        &destination.table_name,
        &chunk.columns,
        &destination.conflict_columns,
        destination.conflict_resolution,
    )?;

    let mut tx = pool.begin().await.map_err(|err| classify_sqlx_error(&err))?;
    // Every identifier in `sql` is validated via `quote_identifier`; all row values are bound parameters...
    let mut query = sqlx::query(AssertSqlSafe(sql));

    for (col_idx, col) in chunk.columns.iter().enumerate() {
        query = bind_column_array(query, col.data_type, &chunk.valid_rows, col_idx);
    }

    let result = query.execute(&mut *tx).await.map_err(|err| classify_sqlx_error(&err))?;
    tx.commit().await.map_err(|err| classify_sqlx_error(&err))?;

    Ok(result.rows_affected())
}

pub async fn write_chunk_row_by_row(
    pool: &PgPool,
    destination: &JobDestination,
    chunk: &ValidatedChunk,
) -> Result<SinkWriteResult> {
    let sql = build_single_row_sql(
        &destination.table_name,
        &chunk.columns,
        &destination.conflict_columns,
        destination.conflict_resolution,
    )?;

    let mut rows_written = 0u64;
    let mut failed_rows = Vec::new();

    for row in &chunk.valid_rows {
        // Every identifier in `sql` is validated via `quote_identifier`; all row values are bound parameters...
        let mut query = sqlx::query(AssertSqlSafe(sql.clone()));
        for (col_idx, col) in chunk.columns.iter().enumerate() {
            let value = row.values.get(col_idx).unwrap_or(&TypedValue::Null);
            query = bind_single_value(query, col.data_type, value);
        }

        match query.execute(pool).await {
            Ok(outcome) => rows_written += outcome.rows_affected(),
            Err(err) => {
                let classified = classify_sqlx_error(&err);
                if classified.is_transient() {
                    return Err(classified);
                }
                failed_rows.push(ErrorReportRow {
                    row_number: row.row_number,
                    failed_field: destination.table_name.clone(),
                    raw_value: format!("row_number={}", row.row_number),
                    error_reason: classified.to_string(),
                });
            }
        }
    }

    Ok(SinkWriteResult {
        rows_written,
        failed_rows,
    })
}

fn build_conflict_clause(
    columns: &[ColumnSpec],
    conflict_columns: &[String],
    conflict_resolution: ConflictResolution,
) -> Result<String> {
    match conflict_resolution {
        ConflictResolution::Insert => Ok(String::new()),
        ConflictResolution::Skip => {
            if conflict_columns.is_empty() {
                return Ok(" ON CONFLICT DO NOTHING".into());
            }
            let quoted_targets = conflict_columns
                .iter()
                .map(|col| quote_identifier(col))
                .collect::<Result<Vec<_>>>()?
                .join(", ");
            Ok(format!(" ON CONFLICT ({quoted_targets}) DO NOTHING"))
        }
        ConflictResolution::Upsert => {
            if conflict_columns.is_empty() {
                return Err(IngestError::InvalidPayload(
                    "conflict_columns cannot be empty for UPSERT".into(),
                ));
            }
            let quoted_targets = conflict_columns
                .iter()
                .map(|col| quote_identifier(col))
                .collect::<Result<Vec<_>>>()?
                .join(", ");

            let conflict_set: HashSet<&str> = conflict_columns.iter().map(String::as_str).collect();
            let updates = columns
                .iter()
                .filter(|col| !conflict_set.contains(col.name.as_str()))
                .map(|col| {
                    let quoted = quote_identifier(&col.name)?;
                    Ok(format!("{quoted} = EXCLUDED.{quoted}"))
                })
                .collect::<Result<Vec<_>>>()?;

            if updates.is_empty() {
                Ok(format!(" ON CONFLICT ({quoted_targets}) DO NOTHING"))
            } else {
                Ok(format!(
                    " ON CONFLICT ({quoted_targets}) DO UPDATE SET {}",
                    updates.join(", ")
                ))
            }
        }
    }
}

fn pg_array_element_type(data_type: ColumnType) -> &'static str {
    match data_type {
        ColumnType::Integer => "bigint",
        ColumnType::Float => "double precision",
        ColumnType::String => "text",
        ColumnType::Boolean => "boolean",
        ColumnType::Date => "date",
        ColumnType::Datetime => "timestamptz",
    }
}

fn bind_column_array<'q>(
    query: Query<'q, Postgres, sqlx::postgres::PgArguments>,
    data_type: ColumnType,
    rows: &[ValidatedRow],
    col_idx: usize,
) -> Query<'q, Postgres, sqlx::postgres::PgArguments> {
    match data_type {
        ColumnType::Integer => {
            let values: Vec<Option<i64>> = rows
                .iter()
                .map(|row| match row.values.get(col_idx) {
                    Some(TypedValue::Integer(num)) => Some(*num),
                    _ => None,
                })
                .collect();
            query.bind(values)
        }
        ColumnType::Float => {
            let values: Vec<Option<f64>> = rows
                .iter()
                .map(|row| match row.values.get(col_idx) {
                    Some(TypedValue::Float(num)) => Some(*num),
                    _ => None,
                })
                .collect();
            query.bind(values)
        }
        ColumnType::String => {
            let values: Vec<Option<String>> = rows
                .iter()
                .map(|row| match row.values.get(col_idx) {
                    Some(TypedValue::Text(text)) => Some(text.clone()),
                    _ => None,
                })
                .collect();
            query.bind(values)
        }
        ColumnType::Boolean => {
            let values: Vec<Option<bool>> = rows
                .iter()
                .map(|row| match row.values.get(col_idx) {
                    Some(TypedValue::Boolean(flag)) => Some(*flag),
                    _ => None,
                })
                .collect();
            query.bind(values)
        }
        ColumnType::Date => {
            let values: Vec<Option<NaiveDate>> = rows
                .iter()
                .map(|row| match row.values.get(col_idx) {
                    Some(TypedValue::Date(date)) => Some(*date),
                    _ => None,
                })
                .collect();
            query.bind(values)
        }
        ColumnType::Datetime => {
            let values: Vec<Option<DateTime<Utc>>> = rows
                .iter()
                .map(|row| match row.values.get(col_idx) {
                    Some(TypedValue::Datetime(dt)) => Some(*dt),
                    _ => None,
                })
                .collect();
            query.bind(values)
        }
    }
}

fn bind_single_value<'q>(
    query: Query<'q, Postgres, sqlx::postgres::PgArguments>,
    data_type: ColumnType,
    value: &TypedValue,
) -> Query<'q, Postgres, sqlx::postgres::PgArguments> {
    match data_type {
        ColumnType::Integer => match value {
            TypedValue::Integer(num) => query.bind(Some(*num)),
            _ => query.bind(None::<i64>),
        },
        ColumnType::Float => match value {
            TypedValue::Float(num) => query.bind(Some(*num)),
            _ => query.bind(None::<f64>),
        },
        ColumnType::String => match value {
            TypedValue::Text(text) => query.bind(Some(text.clone())),
            _ => query.bind(None::<String>),
        },
        ColumnType::Boolean => match value {
            TypedValue::Boolean(flag) => query.bind(Some(*flag)),
            _ => query.bind(None::<bool>),
        },
        ColumnType::Date => match value {
            TypedValue::Date(date) => query.bind(Some(*date)),
            _ => query.bind(None::<NaiveDate>),
        },
        ColumnType::Datetime => match value {
            TypedValue::Datetime(dt) => query.bind(Some(*dt)),
            _ => query.bind(None::<DateTime<Utc>>),
        },
    }
}
