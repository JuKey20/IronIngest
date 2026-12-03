use bytes::{BufMut, BytesMut};
use chrono::{DateTime, NaiveDate, Utc};
use sqlx::PgPool;

use crate::support::ingest::{IngestError, Result};

use super::sink::{classify_sqlx_error, quote_identifier};
use super::validator::{ColumnSpec, TypedValue, ValidatedChunk};

const PGCOPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";
const COPY_FLUSH_THRESHOLD_BYTES: usize = 256 * 1024;
const PG_EPOCH_DATE_DAYS: i32 = 730_120; // NaiveDate(2000-01-01).num_days_from_ce() - 1...
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;

pub fn build_copy_sql(table_name: &str, columns: &[ColumnSpec]) -> Result<String> {
    if columns.is_empty() {
        return Err(IngestError::InvalidPayload(
            "COPY requires at least one target column".into(),
        ));
    }

    let quoted_table = quote_identifier(table_name)?;
    let quoted_columns = columns
        .iter()
        .map(|col| quote_identifier(&col.name))
        .collect::<Result<Vec<_>>>()?
        .join(", ");

    Ok(format!(
        "COPY {quoted_table} ({quoted_columns}) FROM STDIN (FORMAT BINARY)"
    ))
}

pub fn encode_binary_copy_header(buf: &mut BytesMut) {
    buf.put_slice(PGCOPY_SIGNATURE);
    buf.put_i32(0);
    buf.put_i32(0);
}

pub fn encode_binary_copy_row(buf: &mut BytesMut, values: &[TypedValue]) -> Result<()> {
    let field_count = i16::try_from(values.len())
        .map_err(|_| IngestError::InvalidPayload(format!("too many columns for PostgreSQL COPY: {}", values.len())))?;
    buf.put_i16(field_count);

    for value in values {
        match value {
            TypedValue::Null => buf.put_i32(-1),
            TypedValue::Integer(num) => {
                buf.put_i32(8);
                buf.put_i64(*num);
            }
            TypedValue::Float(num) => {
                buf.put_i32(8);
                buf.put_f64(*num);
            }
            TypedValue::Boolean(flag) => {
                buf.put_i32(1);
                buf.put_u8(u8::from(*flag));
            }
            TypedValue::Text(text) => {
                let len = i32::try_from(text.len())
                    .map_err(|_| IngestError::DatabaseRejected("text value exceeds PostgreSQL wire limit".into()))?;
                buf.put_i32(len);
                buf.put_slice(text.as_bytes());
            }
            TypedValue::Date(date) => {
                buf.put_i32(4);
                buf.put_i32(pg_date_days(*date));
            }
            TypedValue::Datetime(dt) => {
                buf.put_i32(8);
                buf.put_i64(pg_timestamp_micros(*dt));
            }
        }
    }

    Ok(())
}

pub fn encode_binary_copy_trailer(buf: &mut BytesMut) {
    buf.put_i16(-1);
}

pub async fn copy_chunk(pool: &PgPool, table_name: &str, chunk: &ValidatedChunk) -> Result<u64> {
    let sql = build_copy_sql(table_name, &chunk.columns)?;
    let mut tx = pool.begin().await.map_err(|err| classify_sqlx_error(&err))?;

    let mut copy_in = tx.copy_in_raw(&sql).await.map_err(|err| classify_sqlx_error(&err))?;

    let mut buffer = BytesMut::with_capacity(COPY_FLUSH_THRESHOLD_BYTES);
    encode_binary_copy_header(&mut buffer);

    for row in &chunk.valid_rows {
        encode_binary_copy_row(&mut buffer, &row.values)?;

        if buffer.len() >= COPY_FLUSH_THRESHOLD_BYTES {
            let slice = buffer.split().freeze();
            copy_in.send(slice).await.map_err(|err| classify_sqlx_error(&err))?;
        }
    }

    encode_binary_copy_trailer(&mut buffer);
    let final_slice = buffer.freeze();
    copy_in
        .send(final_slice)
        .await
        .map_err(|err| classify_sqlx_error(&err))?;

    let rows_written = copy_in.finish().await.map_err(|err| classify_sqlx_error(&err))?;
    tx.commit().await.map_err(|err| classify_sqlx_error(&err))?;

    Ok(rows_written)
}

fn pg_date_days(date: NaiveDate) -> i32 {
    let pg_epoch = NaiveDate::from_ymd_opt(2000, 1, 1);
    match pg_epoch {
        Some(epoch) => (date - epoch).num_days() as i32,
        None => PG_EPOCH_DATE_DAYS,
    }
}

fn pg_timestamp_micros(dt: DateTime<Utc>) -> i64 {
    dt.timestamp_micros() - PG_EPOCH_UNIX_MICROS
}
