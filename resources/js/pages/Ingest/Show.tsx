import { Head, Link } from '@inertiajs/react';
import { useEffect, useState } from 'react';
import type { IngestJobSummary } from './Index';

interface LiveProgress {
    job_id: string;
    status: string;
    current_row: number;
    total_rows: number;
    percentage: number;
    valid_rows_inserted: number;
    invalid_rows_skipped: number;
    error_report_available: boolean;
    error_message: string | null;
}

interface ShowProps {
    job: IngestJobSummary & {
        checksum_sha256: string | null;
        error_message: string | null;
    };
    progress: LiveProgress;
}

const TERMINAL_STATUSES = new Set(['COMPLETED', 'COMPLETED_WITH_WARNINGS', 'FAILED', 'FAILED_THRESHOLD_EXCEEDED']);

export default function Show({ job, progress: initialProgress }: ShowProps) {
    const [progress, setProgress] = useState<LiveProgress>(initialProgress);

    const isTerminal = TERMINAL_STATUSES.has(progress.status);

    useEffect(() => {
        if (isTerminal) {
            return;
        }

        const interval = window.setInterval(async () => {
            try {
                const res = await fetch(`/ingest/${job.id}/progress`, {
                    headers: { Accept: 'application/json' },
                });
                if (!res.ok) return;
                const latest = (await res.json()) as LiveProgress;
                setProgress(latest);
            } catch {
                // Keep polling silently on transient network hiccups...
            }
        }, 1500);

        return () => window.clearInterval(interval);
    }, [job.id, isTerminal]);

    const clampedPct = Math.min(100, Math.max(0, progress.percentage));

    return (
        <>
            <Head title={`Job ${job.job_id} — IronIngest`} />
            <div className="min-h-screen bg-zinc-50 text-zinc-900 dark:bg-zinc-950 dark:text-zinc-100">
                <header className="border-b border-zinc-200 bg-white/80 backdrop-blur dark:border-zinc-800 dark:bg-zinc-900/80">
                    <div className="mx-auto flex max-w-5xl flex-wrap items-center justify-between gap-4 px-6 py-4">
                        <div>
                            <Link
                                href="/ingest"
                                className="text-xs font-medium text-zinc-500 hover:text-zinc-900 dark:text-zinc-400 dark:hover:text-zinc-100"
                            >
                                ← Back to Dashboard
                            </Link>
                            <h1 className="mt-0.5 font-mono text-lg font-semibold">{job.job_id}</h1>
                        </div>

                        <div className="flex items-center gap-3">
                            {progress.error_report_available && (
                                <a
                                    href={`/ingest/${job.id}/error-report`}
                                    className="inline-flex items-center gap-2 rounded-lg border border-amber-500/40 bg-amber-500/10 px-4 py-2 text-sm font-medium text-amber-700 hover:bg-amber-500/20 dark:text-amber-300"
                                >
                                    Download Error Report (.csv)
                                </a>
                            )}
                            <Link
                                href="/ingest/create"
                                className="rounded-lg bg-[#F53003] px-4 py-2 text-sm font-medium text-white hover:bg-[#d82900]"
                            >
                                + New Job
                            </Link>
                        </div>
                    </div>
                </header>

                <main className="mx-auto flex max-w-5xl flex-col gap-6 px-6 py-8">
                    <section className="rounded-xl border border-zinc-200 bg-white p-6 shadow-xs dark:border-zinc-800 dark:bg-zinc-900">
                        <div className="flex flex-wrap items-center justify-between gap-2">
                            <div>
                                <h2 className="text-sm font-medium text-zinc-500 dark:text-zinc-400">
                                    Real-Time Progress
                                </h2>
                                <p className="mt-1 text-2xl font-semibold">{progress.status}</p>
                            </div>
                            <div className="text-right font-mono">
                                <div className="text-2xl font-bold text-[#F53003]">{clampedPct.toFixed(1)}%</div>
                                <div className="text-xs text-zinc-500 dark:text-zinc-400">
                                    {progress.current_row.toLocaleString()}
                                    {progress.total_rows > 0
                                        ? ` / ${progress.total_rows.toLocaleString()} rows`
                                        : ' rows processed'}
                                </div>
                            </div>
                        </div>

                        <div
                            className="mt-4 h-3 w-full overflow-hidden rounded-full bg-zinc-200 dark:bg-zinc-800"
                            role="progressbar"
                            aria-valuenow={Math.round(clampedPct)}
                            aria-valuemin={0}
                            aria-valuemax={100}
                        >
                            <div
                                className="h-full rounded-full bg-[#F53003] transition-all duration-300"
                                style={{ width: `${clampedPct}%` }}
                            />
                        </div>

                        {progress.error_message && (
                            <div className="mt-4 rounded-lg border border-rose-500/30 bg-rose-500/10 p-3 text-sm text-rose-700 dark:text-rose-300">
                                <span className="font-semibold">Failure Reason: </span>
                                {progress.error_message}
                            </div>
                        )}
                    </section>

                    <section className="grid grid-cols-1 gap-4 sm:grid-cols-3">
                        <div className="rounded-xl border border-zinc-200 bg-white p-5 dark:border-zinc-800 dark:bg-zinc-900">
                            <p className="text-xs font-medium uppercase tracking-wider text-zinc-500 dark:text-zinc-400">
                                Target Table
                            </p>
                            <p className="mt-2 font-mono text-base font-semibold">{job.target_table}</p>
                            <p className="mt-1 text-xs text-zinc-500 dark:text-zinc-400">
                                {job.file_format} · {job.conflict_resolution}
                            </p>
                        </div>

                        <div className="rounded-xl border border-zinc-200 bg-white p-5 dark:border-zinc-800 dark:bg-zinc-900">
                            <p className="text-xs font-medium uppercase tracking-wider text-zinc-500 dark:text-zinc-400">
                                Valid Rows Inserted
                            </p>
                            <p className="mt-2 font-mono text-2xl font-bold text-emerald-600 dark:text-emerald-400">
                                {progress.valid_rows_inserted.toLocaleString()}
                            </p>
                        </div>

                        <div className="rounded-xl border border-zinc-200 bg-white p-5 dark:border-zinc-800 dark:bg-zinc-900">
                            <p className="text-xs font-medium uppercase tracking-wider text-zinc-500 dark:text-zinc-400">
                                Invalid Rows Skipped
                            </p>
                            <p className="mt-2 font-mono text-2xl font-bold text-amber-600 dark:text-amber-400">
                                {progress.invalid_rows_skipped.toLocaleString()}
                            </p>
                        </div>
                    </section>

                    <section className="rounded-xl border border-zinc-200 bg-white p-6 text-sm dark:border-zinc-800 dark:bg-zinc-900">
                        <h3 className="font-semibold">Job Metadata</h3>
                        <dl className="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-2">
                            <div>
                                <dt className="text-xs text-zinc-500 dark:text-zinc-400">Source File</dt>
                                <dd className="font-mono text-xs">{job.source_filename}</dd>
                            </div>
                            <div>
                                <dt className="text-xs text-zinc-500 dark:text-zinc-400">Organization</dt>
                                <dd className="font-mono text-xs">{job.organization_id}</dd>
                            </div>
                            {job.checksum_sha256 && (
                                <div className="sm:col-span-2">
                                    <dt className="text-xs text-zinc-500 dark:text-zinc-400">Error Report SHA-256</dt>
                                    <dd className="break-all font-mono text-xs">{job.checksum_sha256}</dd>
                                </div>
                            )}
                        </dl>
                    </section>
                </main>
            </div>
        </>
    );
}
