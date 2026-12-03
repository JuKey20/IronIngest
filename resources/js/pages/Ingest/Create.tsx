import { Head, Link, router, useForm } from '@inertiajs/react';
import { type FormEvent, useState } from 'react';
import { IngestGuide } from '../../components/IngestGuide';

export interface IngestTemplateItem {
    id: number;
    name: string;
    organization_id: string;
    target_table: string;
    file_format: string;
    delimiter: string;
    sheet_name: string | null;
    conflict_resolution: string;
    conflict_columns: string | null;
    column_mapping_json: string;
    batch_size: number;
    strict_mode: boolean;
    max_error_threshold_percent: number;
}

interface CreateProps {
    defaultChunkSize: number;
    streamKey: string;
    templates: IngestTemplateItem[];
}

const DEFAULT_MAPPING = JSON.stringify(
    {
        'No Resi': 'tracking_number',
        Tanggal: 'shipment_date',
        'Berat KG': 'weight_kg',
        Status: 'status',
    },
    null,
    2,
);

export default function Create({ defaultChunkSize, streamKey, templates }: CreateProps) {
    const [selectedTemplateId, setSelectedTemplateId] = useState<string>('');
    const [templateName, setTemplateName] = useState<string>('');
    const [savingTemplate, setSavingTemplate] = useState<boolean>(false);
    const [templateNotice, setTemplateNotice] = useState<string | null>(null);

    const form = useForm<{
        organization_id: string;
        target_table: string;
        file_format: string;
        delimiter: string;
        sheet_name: string;
        conflict_resolution: string;
        conflict_columns: string;
        column_mapping_json: string;
        batch_size: number;
        strict_mode: boolean;
        max_error_threshold_percent: number;
        file: File | null;
    }>({
        organization_id: 'org_default',
        target_table: 'logistics_shipment_logs',
        file_format: 'CSV',
        delimiter: ',',
        sheet_name: '',
        conflict_resolution: 'INSERT',
        conflict_columns: '',
        column_mapping_json: DEFAULT_MAPPING,
        batch_size: defaultChunkSize,
        strict_mode: false,
        max_error_threshold_percent: 10.0,
        file: null,
    });

    function handleSelectTemplate(idValue: string) {
        setSelectedTemplateId(idValue);
        setTemplateNotice(null);

        const found = templates.find((tpl) => String(tpl.id) === idValue);
        if (!found) {
            return;
        }

        form.setData((prev) => ({
            ...prev,
            organization_id: found.organization_id,
            target_table: found.target_table,
            file_format: found.file_format,
            delimiter: found.delimiter,
            sheet_name: found.sheet_name ?? '',
            conflict_resolution: found.conflict_resolution,
            conflict_columns: found.conflict_columns ?? '',
            column_mapping_json: found.column_mapping_json,
            batch_size: found.batch_size,
            strict_mode: found.strict_mode,
            max_error_threshold_percent: found.max_error_threshold_percent,
        }));
        setTemplateNotice(`Template "${found.name}" diterapkan.`);
    }

    function handleSaveTemplate() {
        const name = templateName.trim() || `${form.data.target_table} (${form.data.file_format})`;
        setSavingTemplate(true);
        setTemplateNotice(null);

        router.post(
            '/ingest/templates',
            {
                name,
                organization_id: form.data.organization_id,
                target_table: form.data.target_table,
                file_format: form.data.file_format,
                delimiter: form.data.delimiter,
                sheet_name: form.data.sheet_name || null,
                conflict_resolution: form.data.conflict_resolution,
                conflict_columns: form.data.conflict_columns || null,
                column_mapping_json: form.data.column_mapping_json,
                batch_size: form.data.batch_size,
                strict_mode: form.data.strict_mode,
                max_error_threshold_percent: form.data.max_error_threshold_percent,
            },
            {
                preserveScroll: true,
                preserveState: true,
                onSuccess: () => {
                    setTemplateName('');
                    setTemplateNotice(`Template "${name}" berhasil disimpan!`);
                },
                onError: () => {
                    setTemplateNotice('Gagal menyimpan template. Pastikan target table & JSON mapping valid.');
                },
                onFinish: () => setSavingTemplate(false),
            },
        );
    }

    function handleDeleteTemplate() {
        if (!selectedTemplateId) {
            return;
        }
        const found = templates.find((tpl) => String(tpl.id) === selectedTemplateId);
        router.delete(`/ingest/templates/${selectedTemplateId}`, {
            preserveScroll: true,
            preserveState: true,
            onSuccess: () => {
                setSelectedTemplateId('');
                setTemplateNotice(found ? `Template "${found.name}" dihapus.` : 'Template dihapus.');
            },
        });
    }

    function handleApplySample() {
        setSelectedTemplateId('');
        form.setData((prev) => ({
            ...prev,
            organization_id: 'org_default',
            target_table: 'logistics_shipment_logs',
            file_format: 'CSV',
            delimiter: ',',
            sheet_name: '',
            conflict_resolution: 'UPSERT',
            conflict_columns: 'tracking_number',
            column_mapping_json: DEFAULT_MAPPING,
            batch_size: defaultChunkSize,
            strict_mode: false,
            max_error_threshold_percent: 25.0,
        }));
    }

    function handleSubmit(event: FormEvent<HTMLFormElement>) {
        event.preventDefault();
        form.post('/ingest', {
            forceFormData: true,
        });
    }

    return (
        <>
            <Head title="New Ingestion Job — IronIngest" />
            <div className="min-h-screen bg-zinc-50 text-zinc-900 dark:bg-zinc-950 dark:text-zinc-100">
                <header className="border-b border-zinc-200 bg-white/80 backdrop-blur dark:border-zinc-800 dark:bg-zinc-900/80">
                    <div className="mx-auto flex max-w-4xl items-center justify-between gap-4 px-6 py-4">
                        <div>
                            <Link
                                href="/ingest"
                                className="text-xs font-medium text-zinc-500 hover:text-zinc-900 dark:text-zinc-400 dark:hover:text-zinc-100"
                            >
                                ← Back to Jobs
                            </Link>
                            <h1 className="mt-0.5 text-lg font-semibold">Submit New Ingestion Job</h1>
                        </div>
                        <span className="rounded-md bg-zinc-100 px-2.5 py-1 font-mono text-xs text-zinc-600 dark:bg-zinc-800 dark:text-zinc-300">
                            Stream: {streamKey}
                        </span>
                    </div>
                </header>

                <main className="mx-auto flex max-w-4xl flex-col gap-6 px-6 py-8">
                    <IngestGuide onApplySample={handleApplySample} defaultOpen={templates.length === 0} />

                    <section className="flex flex-col gap-4 rounded-xl border border-zinc-200 bg-white p-5 shadow-xs dark:border-zinc-800 dark:bg-zinc-900">
                        <div className="flex flex-wrap items-center justify-between gap-2">
                            <div>
                                <h2 className="text-sm font-semibold">Saved Templates</h2>
                                <p className="text-xs text-zinc-500 dark:text-zinc-400">
                                    Pilih template tabel yang sudah pernah disimpan, atau simpan konfigurasi form di
                                    bawah agar tidak perlu isi manual lagi.
                                </p>
                            </div>
                            <span className="rounded-full bg-zinc-100 px-2.5 py-0.5 text-xs font-medium text-zinc-600 dark:bg-zinc-800 dark:text-zinc-300">
                                {templates.length} tersimpan
                            </span>
                        </div>

                        <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
                            <div className="flex items-center gap-2">
                                <select
                                    aria-label="Pilih Saved Template"
                                    value={selectedTemplateId}
                                    onChange={(e) => handleSelectTemplate(e.target.value)}
                                    className="w-full rounded-lg border border-zinc-300 bg-white px-3 py-2 text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                >
                                    <option value="">
                                        {templates.length === 0
                                            ? '-- Belum ada template tersimpan --'
                                            : '-- Pilih template tabel... --'}
                                    </option>
                                    {templates.map((tpl) => (
                                        <option key={tpl.id} value={String(tpl.id)}>
                                            {tpl.name} ({tpl.target_table} · {tpl.file_format})
                                        </option>
                                    ))}
                                </select>
                                {selectedTemplateId && (
                                    <button
                                        type="button"
                                        onClick={handleDeleteTemplate}
                                        title="Hapus template terpilih"
                                        className="shrink-0 rounded-lg border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs font-medium text-rose-600 hover:bg-rose-500/20 dark:text-rose-400"
                                    >
                                        Hapus
                                    </button>
                                )}
                            </div>

                            <div className="flex items-center gap-2">
                                <input
                                    type="text"
                                    placeholder={`Nama template (default: ${form.data.target_table})`}
                                    value={templateName}
                                    onChange={(e) => setTemplateName(e.target.value)}
                                    className="w-full rounded-lg border border-zinc-300 bg-white px-3 py-2 text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                />
                                <button
                                    type="button"
                                    disabled={savingTemplate}
                                    onClick={handleSaveTemplate}
                                    className="shrink-0 rounded-lg border border-zinc-300 bg-zinc-900 px-3.5 py-2 text-xs font-medium text-white hover:bg-zinc-800 disabled:opacity-60 dark:border-zinc-700 dark:bg-zinc-100 dark:text-zinc-900 dark:hover:bg-zinc-200"
                                >
                                    {savingTemplate ? 'Menyimpan...' : 'Save Template'}
                                </button>
                            </div>
                        </div>

                        {templateNotice && (
                            <p className="text-xs font-medium text-emerald-600 dark:text-emerald-400">
                                {templateNotice}
                            </p>
                        )}
                    </section>

                    <form
                        onSubmit={handleSubmit}
                        className="flex flex-col gap-6 rounded-xl border border-zinc-200 bg-white p-6 shadow-xs dark:border-zinc-800 dark:bg-zinc-900"
                    >
                        <div className="flex flex-col gap-2">
                            <label htmlFor="ingest-file" className="text-sm font-medium">
                                Source File (.csv or .xlsx)
                            </label>
                            <input
                                id="ingest-file"
                                type="file"
                                accept=".csv,.xlsx"
                                required
                                onChange={(e) => {
                                    const selected = e.target.files?.[0] ?? null;
                                    form.setData('file', selected);
                                    if (selected?.name.toLowerCase().endsWith('.xlsx')) {
                                        form.setData('file_format', 'XLSX');
                                    } else if (selected?.name.toLowerCase().endsWith('.csv')) {
                                        form.setData('file_format', 'CSV');
                                    }
                                }}
                                className="block w-full rounded-lg border border-zinc-300 bg-zinc-50 px-3 py-2 text-sm file:mr-4 file:rounded-md file:border-0 file:bg-[#F53003] file:px-3 file:py-1.5 file:text-xs file:font-medium file:text-white hover:file:bg-[#d82900] dark:border-zinc-700 dark:bg-zinc-950"
                            />
                            {form.errors.file && (
                                <p className="text-xs text-rose-600 dark:text-rose-400">{form.errors.file}</p>
                            )}
                        </div>

                        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
                            <div className="flex flex-col gap-1.5">
                                <label htmlFor="target-table" className="text-sm font-medium">
                                    Target PostgreSQL Table
                                </label>
                                <input
                                    id="target-table"
                                    type="text"
                                    required
                                    value={form.data.target_table}
                                    onChange={(e) => form.setData('target_table', e.target.value)}
                                    className="rounded-lg border border-zinc-300 bg-white px-3 py-2 font-mono text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                />
                                {form.errors.target_table && (
                                    <p className="text-xs text-rose-600 dark:text-rose-400">
                                        {form.errors.target_table}
                                    </p>
                                )}
                            </div>

                            <div className="flex flex-col gap-1.5">
                                <label htmlFor="org-id" className="text-sm font-medium">
                                    Organization ID
                                </label>
                                <input
                                    id="org-id"
                                    type="text"
                                    required
                                    value={form.data.organization_id}
                                    onChange={(e) => form.setData('organization_id', e.target.value)}
                                    className="rounded-lg border border-zinc-300 bg-white px-3 py-2 font-mono text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                />
                            </div>
                        </div>

                        <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
                            <div className="flex flex-col gap-1.5">
                                <label htmlFor="file-format" className="text-sm font-medium">
                                    File Format
                                </label>
                                <select
                                    id="file-format"
                                    value={form.data.file_format}
                                    onChange={(e) => form.setData('file_format', e.target.value)}
                                    className="rounded-lg border border-zinc-300 bg-white px-3 py-2 text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                >
                                    <option value="CSV">CSV</option>
                                    <option value="XLSX">XLSX</option>
                                </select>
                            </div>

                            {form.data.file_format === 'CSV' ? (
                                <div className="flex flex-col gap-1.5">
                                    <label htmlFor="delimiter" className="text-sm font-medium">
                                        Delimiter
                                    </label>
                                    <select
                                        id="delimiter"
                                        value={form.data.delimiter}
                                        onChange={(e) => form.setData('delimiter', e.target.value)}
                                        className="rounded-lg border border-zinc-300 bg-white px-3 py-2 text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                    >
                                        <option value=",">Comma (,)</option>
                                        <option value=";">Semicolon (;)</option>
                                        <option value="|">Pipe (|)</option>
                                        <option value={'\t'}>Tab (\t)</option>
                                    </select>
                                </div>
                            ) : (
                                <div className="flex flex-col gap-1.5">
                                    <label htmlFor="sheet-name" className="text-sm font-medium">
                                        Sheet Name (optional)
                                    </label>
                                    <input
                                        id="sheet-name"
                                        type="text"
                                        placeholder="Active sheet"
                                        value={form.data.sheet_name}
                                        onChange={(e) => form.setData('sheet_name', e.target.value)}
                                        className="rounded-lg border border-zinc-300 bg-white px-3 py-2 text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                    />
                                </div>
                            )}

                            <div className="flex flex-col gap-1.5">
                                <label htmlFor="conflict-resolution" className="text-sm font-medium">
                                    Conflict Strategy
                                </label>
                                <select
                                    id="conflict-resolution"
                                    value={form.data.conflict_resolution}
                                    onChange={(e) => form.setData('conflict_resolution', e.target.value)}
                                    className="rounded-lg border border-zinc-300 bg-white px-3 py-2 text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                >
                                    <option value="INSERT">Binary COPY (INSERT)</option>
                                    <option value="UPSERT">Bulk UNNEST (UPSERT)</option>
                                    <option value="SKIP">ON CONFLICT DO NOTHING (SKIP)</option>
                                </select>
                            </div>
                        </div>

                        {form.data.conflict_resolution !== 'INSERT' && (
                            <div className="flex flex-col gap-1.5">
                                <label htmlFor="conflict-columns" className="text-sm font-medium">
                                    Conflict Columns (comma-separated)
                                </label>
                                <input
                                    id="conflict-columns"
                                    type="text"
                                    placeholder="tracking_number, organization_id"
                                    value={form.data.conflict_columns}
                                    onChange={(e) => form.setData('conflict_columns', e.target.value)}
                                    className="rounded-lg border border-zinc-300 bg-white px-3 py-2 font-mono text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                />
                            </div>
                        )}

                        <div className="flex flex-col gap-1.5">
                            <label htmlFor="column-mapping" className="text-sm font-medium">
                                Column Mapping (JSON: Source Header → Target DB Column)
                            </label>
                            <textarea
                                id="column-mapping"
                                rows={6}
                                required
                                value={form.data.column_mapping_json}
                                onChange={(e) => form.setData('column_mapping_json', e.target.value)}
                                className="rounded-lg border border-zinc-300 bg-zinc-50 p-3 font-mono text-xs dark:border-zinc-700 dark:bg-zinc-950"
                            />
                            {form.errors.column_mapping_json && (
                                <p className="text-xs text-rose-600 dark:text-rose-400">
                                    {form.errors.column_mapping_json}
                                </p>
                            )}
                        </div>

                        <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
                            <div className="flex flex-col gap-1.5">
                                <label htmlFor="batch-size" className="text-sm font-medium">
                                    Batch Size (rows/chunk)
                                </label>
                                <input
                                    id="batch-size"
                                    type="number"
                                    min={1}
                                    value={form.data.batch_size}
                                    onChange={(e) => form.setData('batch_size', Number(e.target.value))}
                                    className="rounded-lg border border-zinc-300 bg-white px-3 py-2 font-mono text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                />
                            </div>

                            <div className="flex flex-col gap-1.5">
                                <label htmlFor="error-threshold" className="text-sm font-medium">
                                    Max Error Threshold (%)
                                </label>
                                <input
                                    id="error-threshold"
                                    type="number"
                                    min={0}
                                    max={100}
                                    step={0.5}
                                    value={form.data.max_error_threshold_percent}
                                    onChange={(e) =>
                                        form.setData('max_error_threshold_percent', Number(e.target.value))
                                    }
                                    className="rounded-lg border border-zinc-300 bg-white px-3 py-2 font-mono text-sm dark:border-zinc-700 dark:bg-zinc-950"
                                />
                            </div>

                            <div className="flex items-end pb-2">
                                <label className="inline-flex cursor-pointer items-center gap-2 text-sm">
                                    <input
                                        type="checkbox"
                                        checked={form.data.strict_mode}
                                        onChange={(e) => form.setData('strict_mode', e.target.checked)}
                                        className="size-4 rounded border-zinc-300 text-[#F53003]"
                                    />
                                    <span>Strict Mode (abort on first error)</span>
                                </label>
                            </div>
                        </div>

                        <div className="flex items-center justify-end gap-3 border-t border-zinc-200 pt-4 dark:border-zinc-800">
                            <Link
                                href="/ingest"
                                className="rounded-lg border border-zinc-300 px-4 py-2 text-sm font-medium hover:bg-zinc-100 dark:border-zinc-700 dark:hover:bg-zinc-800"
                            >
                                Cancel
                            </Link>
                            <button
                                type="submit"
                                disabled={form.processing}
                                className="rounded-lg bg-[#F53003] px-5 py-2 text-sm font-medium text-white transition hover:bg-[#d82900] disabled:opacity-60"
                            >
                                {form.processing ? 'Uploading & Enqueueing...' : 'Enqueue Ingestion Job'}
                            </button>
                        </div>
                    </form>
                </main>
            </div>
        </>
    );
}
