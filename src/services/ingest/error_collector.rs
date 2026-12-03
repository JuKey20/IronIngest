use std::io::{self, BufWriter, Write};

use csv::Writer;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use crate::support::ingest::{ErrorReportRow, IngestError, Result};

struct HashingWriter<W: Write> {
    inner: W,
    hasher: Sha256,
}

impl<W: Write> HashingWriter<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
        }
    }

    fn finish(mut self) -> io::Result<(W, String)> {
        self.inner.flush()?;
        let digest = hex::encode(self.hasher.finalize());
        Ok((self.inner, digest))
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.hasher.update(&buf[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[derive(Debug)]
pub struct ErrorReportArtifact {
    pub file: NamedTempFile,
    pub error_count: u64,
    pub checksum_sha256: String,
}

pub struct ErrorCollector {
    writer: Option<Writer<HashingWriter<BufWriter<NamedTempFile>>>>,
    error_count: u64,
}

impl Default for ErrorCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl ErrorCollector {
    pub fn new() -> Self {
        Self {
            writer: None,
            error_count: 0,
        }
    }

    pub fn error_count(&self) -> u64 {
        self.error_count
    }

    pub fn is_empty(&self) -> bool {
        self.error_count == 0
    }

    pub fn push(&mut self, row: &ErrorReportRow) -> Result<()> {
        let writer = self.ensure_writer()?;
        writer
            .write_record([
                row.row_number.to_string(),
                row.failed_field.clone(),
                row.raw_value.clone(),
                row.error_reason.clone(),
            ])
            .map_err(|err| IngestError::TransientStorage(format!("failed writing error report row: {err}")))?;

        self.error_count += 1;
        Ok(())
    }

    pub fn extend(&mut self, rows: &[ErrorReportRow]) -> Result<()> {
        for row in rows {
            self.push(row)?;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Option<ErrorReportArtifact>> {
        let Some(writer) = self.writer.take() else {
            return Ok(None);
        };

        let hashing_writer = writer
            .into_inner()
            .map_err(|err| IngestError::TransientStorage(format!("failed flushing error report CSV: {err}")))?;

        let (buf_writer, checksum_sha256) = hashing_writer
            .finish()
            .map_err(|err| IngestError::TransientStorage(format!("failed finalizing error report hash: {err}")))?;

        let file = buf_writer
            .into_inner()
            .map_err(|err| IngestError::TransientStorage(format!("failed flushing error report file: {err}")))?;

        Ok(Some(ErrorReportArtifact {
            file,
            error_count: self.error_count,
            checksum_sha256,
        }))
    }

    fn ensure_writer(&mut self) -> Result<&mut Writer<HashingWriter<BufWriter<NamedTempFile>>>> {
        if self.writer.is_none() {
            let temp = NamedTempFile::with_suffix(".csv")
                .map_err(|err| IngestError::TransientStorage(format!("failed creating error report file: {err}")))?;
            let mut csv_writer = Writer::from_writer(HashingWriter::new(BufWriter::new(temp)));
            csv_writer
                .write_record(["row_number", "failed_field", "raw_value", "error_reason"])
                .map_err(|err| IngestError::TransientStorage(format!("failed writing error report header: {err}")))?;
            self.writer = Some(csv_writer);
        }

        self.writer
            .as_mut()
            .ok_or_else(|| IngestError::TransientStorage("error report writer uninitialized".into()))
    }
}
