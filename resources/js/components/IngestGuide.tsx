import { useState } from 'react';

interface IngestGuideProps {
    onApplySample?: () => void;
    defaultOpen?: boolean;
}

const SAMPLE_SQL = `CREATE TABLE IF NOT EXISTS logistics_shipment_logs (
    tracking_number TEXT PRIMARY KEY,
    shipment_date DATE NOT NULL,
    weight_kg DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL
);`;

const SAMPLE_CSV = [
    'No Resi,Tanggal,Berat KG,Status',
    'RESI-0001,2026-12-03,2.5,DELIVERED',
    'RESI-0002,2026-12-03,14.75,IN_TRANSIT',
    'RESI-0003,2026-12-04,0.8,DELIVERED',
    'RESI-0004,2026-12-04,5.2,PENDING',
    'RESI-BAD1,2026-02-30,NaN,IN_TRANSIT',
].join('\n');

export function IngestGuide({ onApplySample, defaultOpen = true }: IngestGuideProps) {
    const [open, setOpen] = useState(defaultOpen);
    const [copiedSql, setCopiedSql] = useState(false);

    function handleDownloadSampleCsv() {
        const blob = new Blob([`${SAMPLE_CSV}\n`], { type: 'text/csv;charset=utf-8;' });
        const url = URL.createObjectURL(blob);
        const link = document.createElement('a');
        link.href = url;
        link.download = 'sample_shipments.csv';
        document.body.appendChild(link);
        link.click();
        document.body.removeChild(link);
        URL.revokeObjectURL(url);
    }

    async function handleCopySql() {
        try {
            await navigator.clipboard.writeText(SAMPLE_SQL);
            setCopiedSql(true);
            window.setTimeout(() => setCopiedSql(false), 2000);
        } catch {
            // Clipboard may be unavailable on non-HTTPS origins...
        }
    }

    return (
        <section className="rounded-xl border border-zinc-200 bg-white shadow-xs dark:border-zinc-800 dark:bg-zinc-900">
            <button
                type="button"
                onClick={() => setOpen((prev) => !prev)}
                aria-expanded={open}
                className="flex w-full items-center justify-between gap-4 px-5 py-4 text-left"
            >
                <div className="flex items-center gap-3">
                    <span className="inline-flex size-7 shrink-0 items-center justify-center rounded-md bg-[#F53003]/10 text-xs font-bold text-[#F53003]">
                        ?
                    </span>
                    <div>
                        <h2 className="text-sm font-semibold">Panduan Step-by-Step Cara Upload &amp; Custom Kolom</h2>
                        <p className="text-xs text-zinc-500 dark:text-zinc-400">
                            Struktur CSV/XLSX 100% bisa di-custom sesuai tabel PostgreSQL Anda.
                        </p>
                    </div>
                </div>
                <span className="text-xs font-medium text-zinc-500 dark:text-zinc-400">
                    {open ? 'Sembunyikan ▲' : 'Lihat Panduan ▼'}
                </span>
            </button>

            {open && (
                <div className="flex flex-col gap-5 border-t border-zinc-200 px-5 py-5 text-sm dark:border-zinc-800">
                    <ol className="flex flex-col gap-4">
                        <li className="flex gap-3">
                            <span className="mt-0.5 inline-flex size-6 shrink-0 items-center justify-center rounded-full bg-zinc-900 text-xs font-semibold text-white dark:bg-zinc-100 dark:text-zinc-900">
                                1
                            </span>
                            <div className="flex flex-1 flex-col gap-2">
                                <p className="font-medium">Siapkan Tabel Target di PostgreSQL (Bebas Custom)</p>
                                <p className="text-xs leading-relaxed text-zinc-600 dark:text-zinc-400">
                                    Anda bebas memakai tabel &amp; nama kolom apa saja di PostgreSQL. IronIngest akan{' '}
                                    <span className="font-medium text-zinc-900 dark:text-zinc-200">
                                        otomatis membaca tipe data kolom
                                    </span>{' '}
                                    (<code className="font-mono">integer</code>,{' '}
                                    <code className="font-mono">float/numeric</code>,{' '}
                                    <code className="font-mono">text</code>, <code className="font-mono">boolean</code>,{' '}
                                    <code className="font-mono">date</code>,{' '}
                                    <code className="font-mono">timestamptz</code>) dari{' '}
                                    <code className="font-mono">information_schema.columns</code>.
                                </p>
                                <div className="relative rounded-lg bg-zinc-950 p-3 text-xs text-zinc-100">
                                    <pre className="overflow-x-auto font-mono leading-relaxed">{SAMPLE_SQL}</pre>
                                    <button
                                        type="button"
                                        onClick={handleCopySql}
                                        className="absolute top-2 right-2 rounded-md bg-zinc-800 px-2.5 py-1 text-[11px] font-medium text-zinc-200 hover:bg-zinc-700"
                                    >
                                        {copiedSql ? 'Tersalin!' : 'Copy SQL'}
                                    </button>
                                </div>
                            </div>
                        </li>

                        <li className="flex gap-3">
                            <span className="mt-0.5 inline-flex size-6 shrink-0 items-center justify-center rounded-full bg-zinc-900 text-xs font-semibold text-white dark:bg-zinc-100 dark:text-zinc-900">
                                2
                            </span>
                            <div className="flex flex-1 flex-col gap-2">
                                <p className="font-medium">Siapkan File .csv atau .xlsx (Header &amp; Row Custom)</p>
                                <ul className="list-disc space-y-1 pl-4 text-xs text-zinc-600 dark:text-zinc-400">
                                    <li>
                                        <strong>Baris 1 (Header):</strong> Nama kolom bebas sesuai file Anda (contoh:{' '}
                                        <code className="font-mono">No Resi,Tanggal,Berat KG,Status</code>).
                                    </li>
                                    <li>
                                        <strong>Baris 2+ (Data):</strong> Tanggal format{' '}
                                        <code className="font-mono">YYYY-MM-DD</code>, datetime{' '}
                                        <code className="font-mono">ISO-8601</code>, desimal pakai titik (
                                        <code className="font-mono">12.5</code>), boolean{' '}
                                        <code className="font-mono">true/false/1/0/yes/no</code>.
                                    </li>
                                    <li>
                                        <strong>Delimiter CSV:</strong> Mendukung koma (
                                        <code className="font-mono">,</code>
                                        ), titik koma (<code className="font-mono">;</code>), pipa (
                                        <code className="font-mono">|</code>), atau tab (
                                        <code className="font-mono">\t</code>
                                        ). Untuk Excel (<code className="font-mono">.xlsx</code>), opsional isi{' '}
                                        <em>Sheet Name</em> jika bukan sheet pertama.
                                    </li>
                                </ul>
                                <div className="flex flex-wrap items-center gap-2 pt-1">
                                    <button
                                        type="button"
                                        onClick={handleDownloadSampleCsv}
                                        className="inline-flex items-center gap-1.5 rounded-lg border border-zinc-300 bg-zinc-50 px-3 py-1.5 text-xs font-medium text-zinc-800 hover:bg-zinc-100 dark:border-zinc-700 dark:bg-zinc-800 dark:text-zinc-100 dark:hover:bg-zinc-700"
                                    >
                                        ↓ Download Contoh CSV (sample_shipments.csv)
                                    </button>
                                    {onApplySample && (
                                        <button
                                            type="button"
                                            onClick={onApplySample}
                                            className="inline-flex items-center gap-1.5 rounded-lg border border-[#F53003]/30 bg-[#F53003]/10 px-3 py-1.5 text-xs font-medium text-[#F53003] hover:bg-[#F53003]/20"
                                        >
                                            Isi Form dengan Preset Contoh
                                        </button>
                                    )}
                                </div>
                            </div>
                        </li>

                        <li className="flex gap-3">
                            <span className="mt-0.5 inline-flex size-6 shrink-0 items-center justify-center rounded-full bg-zinc-900 text-xs font-semibold text-white dark:bg-zinc-100 dark:text-zinc-900">
                                3
                            </span>
                            <div className="flex flex-1 flex-col gap-1">
                                <p className="font-medium">Petakan Header ke Kolom Database di Column Mapping</p>
                                <p className="text-xs leading-relaxed text-zinc-600 dark:text-zinc-400">
                                    Tulis JSON berpasangan{' '}
                                    <code className="font-mono">{'{"Nama Header File": "nama_kolom_db"}'}</code>. Urutan
                                    kolom di file tidak harus sama dengan urutan di database, dan kolom ekstra di file
                                    yang tidak dimasukkan ke mapping akan diabaikan secara otomatis.
                                </p>
                            </div>
                        </li>

                        <li className="flex gap-3">
                            <span className="mt-0.5 inline-flex size-6 shrink-0 items-center justify-center rounded-full bg-zinc-900 text-xs font-semibold text-white dark:bg-zinc-100 dark:text-zinc-900">
                                4
                            </span>
                            <div className="flex flex-1 flex-col gap-1">
                                <p className="font-medium">Pilih Mode Penulisan &amp; Kebijakan Error</p>
                                <ul className="list-disc space-y-1 pl-4 text-xs text-zinc-600 dark:text-zinc-400">
                                    <li>
                                        <strong>INSERT (Binary COPY):</strong> Tercepat untuk impor data baru skala
                                        besar.
                                    </li>
                                    <li>
                                        <strong>UPSERT (Bulk UNNEST):</strong> Update baris jika kolom unik di{' '}
                                        <em>Conflict Columns</em> (misal{' '}
                                        <code className="font-mono">tracking_number</code>) sudah ada.
                                    </li>
                                    <li>
                                        <strong>Strict Mode OFF (disarankan):</strong> Baris yang gagal validasi
                                        (misalnya angka <code className="font-mono">NaN</code> atau tanggal{' '}
                                        <code className="font-mono">2026-02-30</code>) otomatis dilewati dan dikumpulkan
                                        ke file <code className="font-mono">errors_&#123;job_id&#125;.csv</code> selama
                                        persentase error masih di bawah <em>Max Error Threshold (%)</em>.
                                    </li>
                                </ul>
                            </div>
                        </li>

                        <li className="flex gap-3">
                            <span className="mt-0.5 inline-flex size-6 shrink-0 items-center justify-center rounded-full bg-zinc-900 text-xs font-semibold text-white dark:bg-zinc-100 dark:text-zinc-900">
                                5
                            </span>
                            <div className="flex flex-1 flex-col gap-1">
                                <p className="font-medium">Submit &amp; Pantau Progress Real-Time</p>
                                <p className="text-xs leading-relaxed text-zinc-600 dark:text-zinc-400">
                                    Pastikan worker aktif dengan menjalankan{' '}
                                    <code className="rounded bg-zinc-100 px-1.5 py-0.5 font-mono dark:bg-zinc-800">
                                        cargo run -- ingest:work
                                    </code>
                                    . Setelah klik <strong>Enqueue Ingestion Job</strong>, Anda akan diarahkan ke
                                    halaman live progress dan bisa langsung mengunduh{' '}
                                    <code className="font-mono">errors_&#123;job_id&#125;.csv</code> jika ada baris yang
                                    gagal validasi.
                                </p>
                            </div>
                        </li>
                    </ol>
                </div>
            )}
        </section>
    );
}
