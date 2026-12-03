use std::sync::Arc;

pub mod csv_stream;
pub mod storage;
pub mod xlsx_stream;

pub use csv_stream::{parse_csv_chunks, spawn_csv_chunk_stream};
pub use storage::{ByteStreamReader, SeekableInput, StorageFetcher, parse_storage_uri};
pub use xlsx_stream::{parse_xlsx_chunks, spawn_xlsx_chunk_stream};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRow {
    pub row_number: u64,
    pub fields: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawChunk {
    pub headers: Arc<[String]>,
    pub rows: Vec<RawRow>,
}
