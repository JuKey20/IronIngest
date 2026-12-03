use std::io::Read;
use std::sync::Arc;

use csv::{ReaderBuilder, StringRecord};
use tokio::io::BufReader;
use tokio::sync::mpsc;
use tokio_util::io::SyncIoBridge;

use crate::support::ingest::{FileSpec, IngestError, Result};

use super::{ByteStreamReader, RawChunk, RawRow};

pub fn spawn_csv_chunk_stream(
    reader: BufReader<ByteStreamReader>,
    spec: FileSpec,
    batch_size: usize,
    channel_capacity: usize,
) -> mpsc::Receiver<Result<RawChunk>> {
    let (tx, rx) = mpsc::channel(channel_capacity.max(1));

    tokio::task::spawn_blocking(move || {
        let sync_reader = SyncIoBridge::new(reader);
        let outcome = parse_csv_chunks(sync_reader, &spec, batch_size, |chunk| {
            tx.blocking_send(Ok(chunk)).is_ok()
        });

        if let Err(err) = outcome {
            let _ = tx.blocking_send(Err(err));
        }
    });

    rx
}

pub fn parse_csv_chunks<R: Read>(
    reader: R,
    spec: &FileSpec,
    batch_size: usize,
    mut on_chunk: impl FnMut(RawChunk) -> bool,
) -> Result<()> {
    if batch_size == 0 {
        return Err(IngestError::InvalidPayload(
            "batch_size must be greater than zero".into(),
        ));
    }

    let delimiter = spec.delimiter_byte()?;
    let mut csv_reader = ReaderBuilder::new()
        .delimiter(delimiter)
        .quote(b'"')
        .has_headers(spec.has_header)
        .flexible(true)
        .from_reader(reader);

    let mut headers: Option<Arc<[String]>> = if spec.has_header {
        let header_record = csv_reader
            .headers()
            .map_err(|err| IngestError::CorruptFile(format!("failed reading CSV headers: {err}")))?;
        Some(Arc::from(
            header_record
                .iter()
                .map(|field| field.trim().to_owned())
                .collect::<Vec<_>>(),
        ))
    } else {
        None
    };

    let mut record = StringRecord::new();
    let mut rows = Vec::with_capacity(batch_size);
    let mut row_number: u64 = if spec.has_header { 1 } else { 0 };

    loop {
        record.clear();
        let has_next = csv_reader
            .read_record(&mut record)
            .map_err(|err| IngestError::CorruptFile(format!("CSV parse error near row {}: {err}", row_number + 1)))?;

        if !has_next {
            break;
        }

        row_number += 1;

        if is_blank_record(&record) {
            continue;
        }

        let resolved_headers = headers
            .get_or_insert_with(|| Arc::from((0..record.len()).map(|idx| format!("col_{idx}")).collect::<Vec<_>>()));

        let fields = record.iter().map(str::to_owned).collect();
        rows.push(RawRow { row_number, fields });

        if rows.len() >= batch_size {
            let chunk = RawChunk {
                headers: Arc::clone(resolved_headers),
                rows: std::mem::replace(&mut rows, Vec::with_capacity(batch_size)),
            };
            if !on_chunk(chunk) {
                return Ok(());
            }
        }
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

fn is_blank_record(record: &StringRecord) -> bool {
    record.is_empty() || record.iter().all(|field| field.trim().is_empty())
}
