use laravel::db::AnyTransaction;

pub async fn migrate(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    tx.schema()
        .create("ingest_templates", |table| {
            table.id();
            table.big_integer("user_id").nullable().index();
            table.string("name");
            table.string("organization_id").default("org_default");
            table.string("target_table");
            table.string("file_format").length(16).default("CSV");
            table.string("delimiter").length(4).default(",");
            table.string("sheet_name").nullable();
            table.string("conflict_resolution").length(16).default("INSERT");
            table.string("conflict_columns").nullable();
            table.text("column_mapping_json");
            table.big_integer("batch_size").default(5000);
            table.boolean("strict_mode").default(false);
            table.double("max_error_threshold_percent").default(10.0);
            table.timestamps();
        })
        .await
}
