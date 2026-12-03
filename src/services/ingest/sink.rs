use std::collections::HashMap;

use sqlx::{PgPool, Row};

use crate::support::ingest::{ConflictResolution, ErrorReportRow, IngestError, JobDestination, Result};

use super::postgres_copy;
use super::postgres_upsert;
use super::validator::{ColumnSpec, ColumnType, ValidatedChunk};

const MAX_PG_IDENTIFIER_LEN: usize = 63;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SinkWriteResult {
    pub rows_written: u64,
    pub failed_rows: Vec<ErrorReportRow>,
}

#[derive(Debug, Clone)]
pub struct PostgresSink {
    pool: PgPool,
}

impl PostgresSink {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn introspect_table_schema(&self, table_name: &str) -> Result<HashMap<String, ColumnSpec>> {
        introspect_table_schema(&self.pool, table_name).await
    }

    pub async fn write_chunk(
        &self,
        destination: &JobDestination,
        chunk: &ValidatedChunk,
        strict_mode: bool,
    ) -> Result<SinkWriteResult> {
        if chunk.valid_rows.is_empty() {
            return Ok(SinkWriteResult::default());
        }

        let batch_outcome = match destination.conflict_resolution {
            ConflictResolution::Insert => postgres_copy::copy_chunk(&self.pool, &destination.table_name, chunk).await,
            ConflictResolution::Upsert | ConflictResolution::Skip => {
                postgres_upsert::upsert_chunk(&self.pool, destination, chunk).await
            }
        };

        match batch_outcome {
            Ok(rows_written) => Ok(SinkWriteResult {
                rows_written,
                failed_rows: Vec::new(),
            }),
            Err(err) if err.is_transient() || strict_mode => Err(err),
            Err(_) => {
                // Isolate row-level constraint failures so valid rows in the chunk still land...
                postgres_upsert::write_chunk_row_by_row(&self.pool, destination, chunk).await
            }
        }
    }
}

pub fn validate_sql_identifier(ident: &str) -> Result<&str> {
    if ident.is_empty() || ident.len() > MAX_PG_IDENTIFIER_LEN {
        return Err(IngestError::InvalidSqlIdentifier {
            identifier: ident.to_owned(),
            reason: format!("identifier length must be between 1 and {MAX_PG_IDENTIFIER_LEN} characters"),
        });
    }

    let mut chars = ident.chars();
    let Some(first) = chars.next() else {
        return Err(IngestError::InvalidSqlIdentifier {
            identifier: ident.to_owned(),
            reason: "identifier cannot be empty".into(),
        });
    };

    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(IngestError::InvalidSqlIdentifier {
            identifier: ident.to_owned(),
            reason: "identifier must start with an ASCII letter or underscore".into(),
        });
    }

    if !chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
        return Err(IngestError::InvalidSqlIdentifier {
            identifier: ident.to_owned(),
            reason: "identifier may only contain ASCII letters, digits, and underscores".into(),
        });
    }

    Ok(ident)
}

pub fn quote_identifier(ident: &str) -> Result<String> {
    let valid = validate_sql_identifier(ident)?;
    Ok(format!("\"{valid}\""))
}

pub async fn introspect_table_schema(pool: &PgPool, table_name: &str) -> Result<HashMap<String, ColumnSpec>> {
    let valid_table = validate_sql_identifier(table_name)?;

    let rows = sqlx::query(
        "SELECT column_name, udt_name, is_nullable \
         FROM information_schema.columns \
         WHERE table_schema = current_schema() AND table_name = $1 \
         ORDER BY ordinal_position",
    )
    .bind(valid_table)
    .fetch_all(pool)
    .await
    .map_err(|err| classify_sqlx_error(&err))?;

    if rows.is_empty() {
        return Err(IngestError::SchemaMismatch {
            table: valid_table.to_owned(),
            reason: format!("table '{valid_table}' does not exist in current schema"),
        });
    }

    let mut schema = HashMap::with_capacity(rows.len());
    for row in rows {
        let name: String = row.try_get("column_name").map_err(|err| classify_sqlx_error(&err))?;
        let udt_name: String = row.try_get("udt_name").map_err(|err| classify_sqlx_error(&err))?;
        let is_nullable: String = row.try_get("is_nullable").map_err(|err| classify_sqlx_error(&err))?;

        let data_type = map_pg_udt_to_column_type(&udt_name);
        schema.insert(
            name.clone(),
            ColumnSpec {
                name,
                data_type,
                nullable: is_nullable.eq_ignore_ascii_case("YES"),
            },
        );
    }

    Ok(schema)
}

pub fn map_pg_udt_to_column_type(udt_name: &str) -> ColumnType {
    match udt_name.to_ascii_lowercase().as_str() {
        "int2" | "int4" | "int8" | "serial" | "bigserial" => ColumnType::Integer,
        "float4" | "float8" | "numeric" | "decimal" => ColumnType::Float,
        "bool" => ColumnType::Boolean,
        "date" => ColumnType::Date,
        "timestamp" | "timestamptz" => ColumnType::Datetime,
        _ => ColumnType::String,
    }
}

pub fn classify_sqlx_error(err: &sqlx::Error) -> IngestError {
    match err {
        sqlx::Error::Io(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::Tls(_)
        | sqlx::Error::WorkerCrashed => IngestError::TransientDatabase(err.to_string()),
        sqlx::Error::Database(db_err) => {
            if let Some(code) = db_err.code()
                && (code.starts_with("08") || code.starts_with("53") || code.starts_with("57") || code == "40001")
            {
                return IngestError::TransientDatabase(db_err.message().to_owned());
            }
            IngestError::DatabaseRejected(db_err.message().to_owned())
        }
        other => IngestError::DatabaseRejected(other.to_string()),
    }
}
