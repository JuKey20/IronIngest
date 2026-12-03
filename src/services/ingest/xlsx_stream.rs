use std::path::Path;
use std::sync::Arc;

use calamine::{DataRef, Reader, Xlsx, open_workbook};
use tokio::sync::mpsc;

use crate::support::ingest::{FileSpec, IngestError, Result};

use super::{RawChunk, RawRow, SeekableInput};

pub fn spawn_xlsx_chunk_stream(
    input: SeekableInput,
    spec: FileSpec,
    batch_size: usize,
    channel_capacity: usize,
) -> mpsc::Receiver<Result<RawChunk>> {
    let (tx, rx) = mpsc::channel(channel_capacity.max(1));

    tokio::task::spawn_blocking(move || {
        let outcome = parse_xlsx_chunks(input.path(), &spec, batch_size, |chunk| {
            tx.blocking_send(Ok(chunk)).is_ok()
        });

        if let Err(err) = outcome {
            let _ = tx.blocking_send(Err(err));
        }
    });

    rx
}

pub fn parse_xlsx_chunks(
    path: &Path,
    spec: &FileSpec,
    batch_size: usize,
    mut on_chunk: impl FnMut(RawChunk) -> bool,
) -> Result<()> {
    if batch_size == 0 {
        return Err(IngestError::InvalidPayload(
            "batch_size must be greater than zero".into(),
        ));
    }

    let mut workbook: Xlsx<_> =
        open_workbook(path).map_err(|err| IngestError::CorruptFile(format!("failed opening XLSX workbook: {err}")))?;

    let sheet_name = resolve_sheet_name(&workbook, spec.sheet_name.as_deref())?;
    let mut cells = workbook
        .worksheet_cells_reader(&sheet_name)
        .map_err(|err| IngestError::CorruptFile(format!("failed reading worksheet '{sheet_name}': {err}")))?;

    let mut headers: Option<Arc<[String]>> = None;
    let mut rows = Vec::with_capacity(batch_size);
    let mut current_row_idx: Option<u32> = None;
    let mut current_fields: Vec<String> = Vec::new();

    while let Some(cell) = cells
        .next_cell()
        .map_err(|err| IngestError::CorruptFile(format!("XLSX cell stream error: {err}")))?
    {
        let (row_idx, col_idx) = cell.get_position();
        let value = format_cell_value(cell.get_value());

        if let Some(active_row) = current_row_idx
            && row_idx != active_row
        {
            let flushed = std::mem::take(&mut current_fields);
            if !push_completed_row(
                active_row,
                flushed,
                spec.has_header,
                batch_size,
                &mut headers,
                &mut rows,
                &mut on_chunk,
            ) {
                return Ok(());
            }
        }

        current_row_idx = Some(row_idx);
        let target_col = col_idx as usize;
        if current_fields.len() <= target_col {
            current_fields.resize(target_col + 1, String::new());
        }
        current_fields[target_col] = value;
    }

    if let Some(last_row) = current_row_idx
        && !push_completed_row(
            last_row,
            current_fields,
            spec.has_header,
            batch_size,
            &mut headers,
            &mut rows,
            &mut on_chunk,
        )
    {
        return Ok(());
    }

    if !rows.is_empty()
        && let Some(resolved_headers) = headers
    {
        let _ = on_chunk(RawChunk {
            headers: resolved_headers,
            rows,
        });
    }

    Ok(())
}

fn resolve_sheet_name<RS: std::io::Read + std::io::Seek>(
    workbook: &Xlsx<RS>,
    requested: Option<&str>,
) -> Result<String> {
    let sheet_names = workbook.sheet_names();
    if sheet_names.is_empty() {
        return Err(IngestError::CorruptFile("XLSX workbook contains no worksheets".into()));
    }

    match requested.map(str::trim).filter(|name| !name.is_empty()) {
        Some(name) => {
            if sheet_names.iter().any(|candidate| candidate == name) {
                Ok(name.to_owned())
            } else {
                Err(IngestError::CorruptFile(format!(
                    "worksheet '{name}' not found in XLSX workbook"
                )))
            }
        }
        None => Ok(sheet_names[0].clone()),
    }
}

fn push_completed_row(
    row_idx: u32,
    mut fields: Vec<String>,
    has_header: bool,
    batch_size: usize,
    headers: &mut Option<Arc<[String]>>,
    rows: &mut Vec<RawRow>,
    on_chunk: &mut impl FnMut(RawChunk) -> bool,
) -> bool {
    if fields.is_empty() || fields.iter().all(|cell| cell.trim().is_empty()) {
        return true;
    }

    if headers.is_none() {
        if has_header {
            *headers = Some(Arc::from(
                fields
                    .into_iter()
                    .map(|cell| cell.trim().to_owned())
                    .collect::<Vec<_>>(),
            ));
            return true;
        }

        *headers = Some(Arc::from(
            (0..fields.len()).map(|idx| format!("col_{idx}")).collect::<Vec<_>>(),
        ));
    }

    if let Some(resolved_headers) = headers.as_ref() {
        if fields.len() < resolved_headers.len() {
            fields.resize(resolved_headers.len(), String::new());
        }

        rows.push(RawRow {
            row_number: u64::from(row_idx) + 1,
            fields,
        });

        if rows.len() >= batch_size {
            let chunk = RawChunk {
                headers: Arc::clone(resolved_headers),
                rows: std::mem::replace(rows, Vec::with_capacity(batch_size)),
            };
            return on_chunk(chunk);
        }
    }

    true
}

fn format_cell_value(cell: &DataRef<'_>) -> String {
    match cell {
        DataRef::Empty => String::new(),
        DataRef::String(value) => value.clone(),
        DataRef::SharedString(value) => (*value).to_owned(),
        DataRef::Int(value) => value.to_string(),
        DataRef::Float(value) => {
            if value.fract() == 0.0 && value.is_finite() && *value >= i64::MIN as f64 && *value <= i64::MAX as f64 {
                format!("{}", *value as i64)
            } else {
                value.to_string()
            }
        }
        DataRef::Bool(value) => value.to_string(),
        DataRef::DateTime(value) => value.as_f64().to_string(),
        DataRef::DateTimeIso(value) | DataRef::DurationIso(value) => value.clone(),
        DataRef::Error(err) => format!("#ERR:{err:?}"),
    }
}
