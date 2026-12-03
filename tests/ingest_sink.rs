use app::services::ingest::{
    ColumnSpec, ColumnType, TypedValue, build_copy_sql, build_single_row_sql, build_unnest_upsert_sql,
    encode_binary_copy_header, encode_binary_copy_row, encode_binary_copy_trailer, map_pg_udt_to_column_type,
    validate_sql_identifier,
};
use app::support::ingest::{ConflictResolution, IngestError};
use bytes::BytesMut;
use chrono::{DateTime, NaiveDate, Utc};

fn sample_columns() -> Vec<ColumnSpec> {
    vec![
        ColumnSpec {
            name: "tracking_number".into(),
            data_type: ColumnType::String,
            nullable: false,
        },
        ColumnSpec {
            name: "organization_id".into(),
            data_type: ColumnType::String,
            nullable: false,
        },
        ColumnSpec {
            name: "weight_kg".into(),
            data_type: ColumnType::Float,
            nullable: false,
        },
        ColumnSpec {
            name: "shipment_date".into(),
            data_type: ColumnType::Date,
            nullable: false,
        },
    ]
}

#[test]
fn sql_identifier_guard_blocks_injection_attempts() {
    assert_eq!(
        validate_sql_identifier("logistics_shipment_logs").unwrap(),
        "logistics_shipment_logs"
    );
    assert_eq!(validate_sql_identifier("_internal_2").unwrap(), "_internal_2");

    let malicious = [
        "",
        "1starts_with_digit",
        "users; DROP TABLE users;--",
        "shipments\" OR 1=1--",
        "bad name",
        "schema.table",
        &"a".repeat(64),
    ];

    for ident in malicious {
        let err = validate_sql_identifier(ident).unwrap_err();
        assert!(matches!(err, IngestError::InvalidSqlIdentifier { .. }));
        assert!(err.is_fatal());
    }
}

#[test]
fn maps_postgres_udt_names_to_validator_column_types() {
    assert_eq!(map_pg_udt_to_column_type("int8"), ColumnType::Integer);
    assert_eq!(map_pg_udt_to_column_type("int4"), ColumnType::Integer);
    assert_eq!(map_pg_udt_to_column_type("float8"), ColumnType::Float);
    assert_eq!(map_pg_udt_to_column_type("numeric"), ColumnType::Float);
    assert_eq!(map_pg_udt_to_column_type("bool"), ColumnType::Boolean);
    assert_eq!(map_pg_udt_to_column_type("date"), ColumnType::Date);
    assert_eq!(map_pg_udt_to_column_type("timestamptz"), ColumnType::Datetime);
    assert_eq!(map_pg_udt_to_column_type("varchar"), ColumnType::String);
}

#[test]
fn builds_safe_binary_copy_sql_and_encodes_pgcopy_wire_format() {
    let cols = sample_columns();
    let sql = build_copy_sql("logistics_shipment_logs", &cols).unwrap();
    assert_eq!(
        sql,
        "COPY \"logistics_shipment_logs\" (\"tracking_number\", \"organization_id\", \"weight_kg\", \"shipment_date\") FROM STDIN (FORMAT BINARY)"
    );

    let mut buf = BytesMut::new();
    encode_binary_copy_header(&mut buf);
    assert_eq!(&buf[..11], b"PGCOPY\n\xff\r\n\0");
    assert_eq!(buf.len(), 19);

    let pg_epoch_date = NaiveDate::from_ymd_opt(2000, 1, 1).unwrap();
    let pg_epoch_dt = DateTime::<Utc>::from_timestamp(946_684_800, 0).unwrap();

    encode_binary_copy_row(
        &mut buf,
        &[
            TypedValue::Text("RESI-1".into()),
            TypedValue::Null,
            TypedValue::Integer(42),
            TypedValue::Boolean(true),
            TypedValue::Date(pg_epoch_date),
            TypedValue::Datetime(pg_epoch_dt),
        ],
    )
    .unwrap();
    encode_binary_copy_trailer(&mut buf);

    // Last 2 bytes must be -1i16 trailer (0xFF, 0xFF).
    assert_eq!(&buf[buf.len() - 2..], &[0xFF, 0xFF]);
}

#[test]
fn builds_parameterized_unnest_upsert_and_skip_sql() {
    let cols = sample_columns();
    let conflict = vec!["tracking_number".into(), "organization_id".into()];

    let upsert_sql =
        build_unnest_upsert_sql("logistics_shipment_logs", &cols, &conflict, ConflictResolution::Upsert).unwrap();
    assert_eq!(
        upsert_sql,
        "INSERT INTO \"logistics_shipment_logs\" (\"tracking_number\", \"organization_id\", \"weight_kg\", \"shipment_date\") \
         SELECT * FROM UNNEST($1::text[], $2::text[], $3::double precision[], $4::date[]) \
         ON CONFLICT (\"tracking_number\", \"organization_id\") \
         DO UPDATE SET \"weight_kg\" = EXCLUDED.\"weight_kg\", \"shipment_date\" = EXCLUDED.\"shipment_date\""
    );

    let skip_sql =
        build_unnest_upsert_sql("logistics_shipment_logs", &cols, &conflict, ConflictResolution::Skip).unwrap();
    assert!(skip_sql.ends_with("ON CONFLICT (\"tracking_number\", \"organization_id\") DO NOTHING"));

    let single_sql =
        build_single_row_sql("logistics_shipment_logs", &cols, &conflict, ConflictResolution::Upsert).unwrap();
    assert!(single_sql.contains("VALUES ($1, $2, $3, $4)"));
    assert!(single_sql.contains("ON CONFLICT (\"tracking_number\", \"organization_id\") DO UPDATE SET"));
}

#[test]
fn rejects_sql_injection_in_conflict_columns() {
    let cols = sample_columns();
    let err = build_unnest_upsert_sql(
        "logistics_shipment_logs",
        &cols,
        &["tracking_number); DROP TABLE users;--".into()],
        ConflictResolution::Upsert,
    )
    .unwrap_err();

    assert!(matches!(err, IngestError::InvalidSqlIdentifier { .. }));
}
