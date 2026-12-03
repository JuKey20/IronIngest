import { Head, Link } from '@inertiajs/react';
import { IngestGuide } from '../../components/IngestGuide';

export interface IngestJobSummary {
    id: number;
    job_id: string;
    organization_id: string;
    source_filename: string;
    file_format: string;
    target_table: string;
    conflict_resolution: string;
    status: string;
    total_rows_read: number;
    valid_rows_inserted: number;
    invalid_rows_skipped: number;
    error_report_path: string | null;
    created_at: string;
}

interface IndexProps {
    jobs: IngestJobSummary[];
}

function statusBadgeClass(status: string): string {
    switch (status) {
        case 'COMPLETED':
            return 'bg-emerald-500/15 text-emerald-700 ring-emerald-500/30 dark:text-emerald-300';
        case 'COMPLETED_WITH_WARNINGS':
            return 'bg-amber-500/15 text-amber-700 ring-amber-500/30 dark:text-amber-300';
        case 'FAILED':
        case 'FAILED_THRESHOLD_EXCEEDED':
            return 'bg-rose-500/15 text-rose-700 ring-rose-500/30 dark:text-rose-300';
        default:
            return 'bg-sky-500/15 text-sky-700 ring-sky-500/30 dark:text-sky-300';
    }
}

export default function Index({ jobs }: IndexProps) {
    return (
        <>
            <Head title="IronIngest Dashboard" />
            <div className="min-h-screen bg-zinc-50 text-zinc-900 dark:bg-zinc-950 dark:text-zinc-100">
                <header className="border-b border-zinc-200 bg-white/80 backdrop-blur dark:border-zinc-800 dark:bg-zinc-900/80">
                    <div className="mx-auto flex max-w-6xl items-center justify-between gap-4 px-6 py-4">
                        <div className="flex items-center gap-3">
                            <span className="inline-flex size-9 items-center justify-center rounded-lg bg-[#F53003] font-bold text-white">
                                II
                            </span>
                            <div>
                                <h1 className="text-lg font-semibold tracking-tight">IronIngest Engine</h1>
                                <p className="text-xs text-zinc-500 dark:text-zinc-400">
                                    High-Throughput Streaming Ingestion Control Plane
                                </p>
                            </div>
                        </div>

                        <Link
                            href="/ingest/create"
                            className="inline-flex items-center gap-2 rounded-lg bg-[#F53003] px-4 py-2 text-sm font-medium text-white shadow-xs transition hover:bg-[#d82900]"
                        >
                            + New Ingestion Job
                        </Link>
                    </div>
                </header>

                <main className="mx-auto flex max-w-6xl flex-col gap-6 px-6 py-8">
                    <IngestGuide defaultOpen={jobs.length === 0} />

                    <div className="flex flex-wrap items-center justify-between gap-4">
                        <div>
                            <h2 className="text-xl font-semibold">Recent Ingestion Jobs</h2>
                            <p className="text-sm text-zinc-500 dark:text-zinc-400">
                                Monitor Redis Stream jobs, row throughput, and validation error reports.
                            </p>
                        </div>
                        <div className="text-sm text-zinc-500 dark:text-zinc-400">
                            Showing <span className="font-medium text-zinc-900 dark:text-zinc-100">{jobs.length}</span>{' '}
                            jobs
                        </div>
                    </div>

                    {jobs.length === 0 ? (
                        <div className="rounded-xl border border-dashed border-zinc-300 bg-white p-12 text-center dark:border-zinc-800 dark:bg-zinc-900">
                            <p className="text-base font-medium">No ingestion jobs submitted yet</p>
                            <p className="mt-1 text-sm text-zinc-500 dark:text-zinc-400">
                                Upload a CSV or XLSX file to stream it into PostgreSQL via IronIngest.
                            </p>
                            <div className="mt-6">
                                <Link
                                    href="/ingest/create"
                                    className="inline-flex items-center rounded-lg bg-zinc-900 px-4 py-2 text-sm font-medium text-white hover:bg-zinc-800 dark:bg-zinc-100 dark:text-zinc-900 dark:hover:bg-zinc-200"
                                >
                                    Upload First File
                                </Link>
                            </div>
                        </div>
                    ) : (
                        <div className="overflow-hidden rounded-xl border border-zinc-200 bg-white shadow-xs dark:border-zinc-800 dark:bg-zinc-900">
                            <div className="overflow-x-auto">
                                <table className="min-w-full divide-y divide-zinc-200 text-left text-sm dark:divide-zinc-800">
                                    <thead className="bg-zinc-50 text-xs font-semibold uppercase tracking-wider text-zinc-500 dark:bg-zinc-950/60 dark:text-zinc-400">
                                        <tr>
                                            <th className="px-4 py-3">Job ID / File</th>
                                            <th className="px-4 py-3">Target Table</th>
                                            <th className="px-4 py-3">Format</th>
                                            <th className="px-4 py-3">Status</th>
                                            <th className="px-4 py-3 text-right">Valid / Skipped</th>
                                            <th className="px-4 py-3 text-right">Action</th>
                                        </tr>
                                    </thead>
                                    <tbody className="divide-y divide-zinc-200 dark:divide-zinc-800">
                                        {jobs.map((job) => (
                                            <tr
                                                key={job.id}
                                                className="transition hover:bg-zinc-50/70 dark:hover:bg-zinc-800/40"
                                            >
                                                <td className="px-4 py-3">
                                                    <div className="font-mono text-xs font-medium text-zinc-900 dark:text-zinc-100">
                                                        {job.job_id}
                                                    </div>
                                                    <div className="text-xs text-zinc-500 dark:text-zinc-400">
                                                        {job.source_filename}
                                                    </div>
                                                </td>
                                                <td className="px-4 py-3 font-mono text-xs">{job.target_table}</td>
                                                <td className="px-4 py-3 text-xs">
                                                    {job.file_format} · {job.conflict_resolution}
                                                </td>
                                                <td className="px-4 py-3">
                                                    <span
                                                        className={`inline-flex items-center rounded-full px-2.5 py-0.5 text-xs font-medium ring-1 ring-inset ${statusBadgeClass(job.status)}`}
                                                    >
                                                        {job.status}
                                                    </span>
                                                </td>
                                                <td className="px-4 py-3 text-right font-mono text-xs">
                                                    <span className="text-emerald-600 dark:text-emerald-400">
                                                        {job.valid_rows_inserted.toLocaleString()}
                                                    </span>
                                                    {' / '}
                                                    <span className="text-amber-600 dark:text-amber-400">
                                                        {job.invalid_rows_skipped.toLocaleString()}
                                                    </span>
                                                </td>
                                                <td className="px-4 py-3 text-right">
                                                    <Link
                                                        href={`/ingest/${job.id}`}
                                                        className="text-xs font-medium text-[#F53003] hover:underline"
                                                    >
                                                        Inspect →
                                                    </Link>
                                                </td>
                                            </tr>
                                        ))}
                                    </tbody>
                                </table>
                            </div>
                        </div>
                    )}
                </main>
            </div>
        </>
    );
}
