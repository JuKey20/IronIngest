use std::hint::black_box;
use std::io::Cursor;

use app::services::ingest::parse_csv_chunks;
use app::support::ingest::{FileFormat, FileSpec};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};

fn build_one_million_row_csv() -> Vec<u8> {
    let mut data = Vec::with_capacity(48 * 1024 * 1024);
    data.extend_from_slice(b"No Resi,Tanggal,Berat KG,Status\n");
    for idx in 1..=1_000_000u32 {
        let line = format!("RESI-{idx:07},2026-12-03,12.5,DELIVERED\n");
        data.extend_from_slice(line.as_bytes());
    }
    data
}

fn bench_csv_stream_one_million_records(c: &mut Criterion) {
    let payload = build_one_million_row_csv();
    let spec = FileSpec {
        format: FileFormat::Csv,
        delimiter: ",".into(),
        has_header: true,
        sheet_name: None,
    };

    let mut group = c.benchmark_group("csv_stream_parser");
    group.sample_size(10);
    group.throughput(Throughput::Elements(1_000_000));
    group.bench_function("parse_1m_records_chunk_5000", |b| {
        b.iter(|| {
            let mut total = 0usize;
            parse_csv_chunks(Cursor::new(&payload), &spec, 5000, |chunk| {
                total += chunk.rows.len();
                true
            })
            .expect("benchmark CSV should parse cleanly");
            black_box(total)
        });
    });
    group.finish();
}

criterion_group!(benches, bench_csv_stream_one_million_records);
criterion_main!(benches);
