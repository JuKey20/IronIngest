use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("ingest_jobs", |table| {
            table.id();
            table.string("job_id").unique();
            table.big_integer("user_id").nullable().index();
            table.string("organization_id").index();
            table.string("source_filename");
            table.string("storage_path");
            table.string("file_format").length(16);
            table.string("delimiter").length(4).default(",");
            table.string("target_table");
            table.string("conflict_resolution").length(16).default("INSERT");
            table.string("status").length(32).default("QUEUED").index();
            table.big_integer("total_rows_read").default(0);
            table.big_integer("valid_rows_inserted").default(0);
            table.big_integer("invalid_rows_skipped").default(0);
            table.string("error_report_path").nullable();
            table.string("checksum_sha256").length(64).nullable();
            table.text("error_message").nullable();
            table.timestamps();
        })
        .await
}
