# # A meta_auto_loader_table works best when it stores one row per target table (across bronze, silver, and gold) with structured columns for ingestion/Auto Loader settings, schema/version control, data-quality validation rules, and SCD/merge behavior, plus a properties (MAP<STRING, STRING> or VARIANT/JSON) column for layer-specific overrides.
# 
## a( Table creation
CREATE TABLE IF NOT EXISTS meta.auto_loader_config (
    -- Identity & Medallion Routing
    config_id               STRING        NOT NULL,
    target_catalog          STRING        NOT NULL,
    target_schema           STRING        NOT NULL, -- e.g. bronze, silver, gold
    target_table            STRING        NOT NULL,
    medallion_layer         STRING        NOT NULL, -- BRONZE | SILVER | GOLD
    pipeline_type           STRING        NOT NULL, -- STREAMING_TABLE | MATERIALIZED_VIEW | BATCH_MERGE
    is_enabled              BOOLEAN       NOT NULL,
    priority_order          INT,

    -- Source & Auto Loader (cloudFiles) Settings
    source_type             STRING,                 -- VOLUME_FILES | DELTA_TABLE | SQL_QUERY
    source_path             STRING,                 -- e.g. /Volumes/<cat>/bronze/raw_files/<entity>/
    source_table            STRING,                 -- Upstream table for Silver/Gold transformations
    file_format             STRING,                 -- csv | json | parquet | avro | binaryFile
    schema_location         STRING,                 -- cloudFiles.schemaLocation for Auto Loader
    checkpoint_location     STRING,                 -- Checkpoint path for streaming/merge state
    loader_options_json     STRING,                 -- JSON string of cloudFiles.* options (header, inferSchema, etc.)

    -- Schema & Version Control
    schema_mode             STRING,                 -- addNewColumns | rescue | failOnNewColumns | none
    schema_evolution_mode   STRING,                 -- addNewColumns | rescue | none
    expected_schema_json    STRING,                 -- Optional explicit DDL/JSON schema contract
    schema_version          STRING        NOT NULL, -- e.g. v1.0, v1.1
    rule_version            STRING        NOT NULL, -- e.g. r1.0

    -- Data Quality & Validation Rules
    primary_key_cols        ARRAY<STRING>,          -- e.g. ARRAY('trip_id')
    partition_cols          ARRAY<STRING>,          -- e.g. ARRAY('event_date', 'city')
    not_null_cols           ARRAY<STRING>,          -- Mandatory non-null columns
    unique_key_cols         ARRAY<STRING>,          -- Business/natural key for deduplication
    validation_rules_json   STRING,                 -- JSON array of checks: {name, expr, action: quarantine|drop|fail|warn}
    quarantine_table        STRING,                 -- Target quarantine table if action = quarantine

    -- SCD & Load Strategy (Silver / Gold)
    scd_type                STRING,                 -- NONE | SCD1 | SCD2
    sequence_by_col         STRING,                 -- Ordering/version column (e.g. updated_at, event_ts)
    scd_tracked_cols        ARRAY<STRING>,          -- Columns that trigger a new SCD2 version
    effective_start_col     STRING,                 -- e.g. effective_from
    effective_end_col       STRING,                 -- e.g. effective_to
    is_current_col          STRING,                 -- e.g. is_current
    soft_delete_expr        STRING,                 -- Optional condition marking deleted records

    -- Flexible Extensible Properties
    table_properties        MAP<STRING, STRING>,    -- Delta TBLPROPERTIES (e.g. delta.enableChangeDataFeed = true)
    custom_props            MAP<STRING, STRING>,    -- Extra flags (e.g. alert_email, watermark_delay, currency)

    -- Audit Metadata
    created_by              STRING,
    created_at              TIMESTAMP,
    updated_at              TIMESTAMP
)
USING DELTA
PARTITIONED BY (medallion_layer)
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true'
);



## B) sample ROWS

INSERT INTO meta.auto_loader_config VALUES
-- 1. Bronze: Auto Loader ingestion from Volume
(
    'cfg_trips_bronze_v1',
    'transportation',
    'bronze',
    'raw_trips',
    'BRONZE',
    'STREAMING_TABLE',
    true,
    1,
    'VOLUME_FILES',
    '/Volumes/transportation/bronze/raw_files/trips/',
    NULL,
    'csv',
    '/Volumes/transportation/bronze/_schemas/raw_trips',
    '/Volumes/transportation/bronze/_checkpoints/raw_trips',
    '{"header": "true", "cloudFiles.inferColumnTypes": "true"}',
    'rescue',
    'addNewColumns',
    NULL,
    'v1.0',
    'v1.0',
    ARRAY('trip_id'),
    ARRAY('ingestion_date'),
    ARRAY('trip_id', 'fare_amount'),
    ARRAY('trip_id'),
    '[{"name": "positive_fare", "expr": "CAST(fare_amount AS DOUBLE) >= 0", "action": "quarantine"}]',
    'transportation.bronze.quarantine_raw_trips',
    'NONE',
    'ingestion_ts',
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    MAP('delta.autoOptimize.optimizeWrite', 'true', 'delta.autoOptimize.autoCompact', 'true'),
    MAP('source_system', 'dispatch_feed', 'region_format', 'IN_METRO'),
    'pipeline_admin',
    current_timestamp(),
    current_timestamp()
),
-- 2. Silver: Cleansed & SCD Type 2 dimension/entity table
(
    'cfg_drivers_silver_v1',
    'transportation',
    'silver',
    'dim_drivers',
    'SILVER',
    'BATCH_MERGE',
    true,
    2,
    'DELTA_TABLE',
    NULL,
    'transportation.bronze.raw_drivers',
    NULL,
    NULL,
    '/Volumes/transportation/silver/_checkpoints/dim_drivers',
    NULL,
    'addNewColumns',
    'addNewColumns',
    NULL,
    'v1.0',
    'v1.2',
    ARRAY('driver_sk'),
    ARRAY('city'),
    ARRAY('driver_id', 'license_plate', 'updated_at'),
    ARRAY('driver_id'),
    '[{"name": "valid_plate", "expr": "license_plate IS NOT NULL AND length(trim(license_plate)) >= 6", "action": "quarantine"}]',
    'transportation.silver.quarantine_dim_drivers',
    'SCD2',
    'updated_at',
    ARRAY('city', 'license_plate', 'vehicle_category', 'status'),
    'effective_from',
    'effective_to',
    'is_current',
    'is_deleted = true',
    MAP('delta.enableChangeDataFeed', 'true'),
    MAP('domain', 'fleet_management'),
    'pipeline_admin',
    current_timestamp(),
    current_timestamp()
),
-- 3. Gold: Aggregated / serving table with SCD1 or snapshot refresh
(
    'cfg_city_kpis_gold_v1',
    'transportation',
    'gold',
    'city_daily_kpis',
    'GOLD',
    'MATERIALIZED_VIEW',
    true,
    3,
    'DELTA_TABLE',
    NULL,
    'transportation.silver.fact_trips',
    NULL,
    NULL,
    NULL,
    NULL,
    'none',
    'none',
    NULL,
    'v1.0',
    'v1.0',
    ARRAY('trip_date', 'city'),
    ARRAY('trip_date'),
    ARRAY('trip_date', 'city', 'total_trips', 'gross_revenue'),
    ARRAY('trip_date', 'city'),
    '[{"name": "non_negative_revenue", "expr": "gross_revenue >= 0", "action": "fail"}]',
    NULL,
    'SCD1',
    'trip_date',
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    MAP('delta.autoOptimize.optimizeWrite', 'true'),
    MAP('sla_hours', '2', 'consumer', 'exec_dashboard'),
    'pipeline_admin',
    current_timestamp(),
    current_timestamp()
);

## C) Design

### How Your Pipeline Engine Consumes This Table

    Query active rules per layer: Read rows where is_enabled = true and medallion_layer = 'BRONZE' (ordered by priority_order).

    Drive Auto Loader dynamically: Pass file_format, schemaLocation, and loader_options_json into spark.readStream.format("cloudFiles")... instead of hardcoding paths per table.

    Apply validation rules from validation_rules_json: Parse the JSON list and route failing rows based on action (quarantine writes to quarantine_table, drop filters them out, fail raises an error to halt the run).

###     Apply SCD/Merge logic:

        NONE: Append-only / streaming table write (Bronze).

        SCD1: Overwrite matching business keys (unique_key_cols) using sequence_by_col for latest-record ordering.

        SCD2: Expire prior active rows (effective_to, is_current = false) when scd_tracked_cols change and insert new active versions (is_current = true).

    Track versions: Stamp schema_version and rule_version into audit columns or run logs so you can trace which rule set produced any batch of rows.

### Practical Design Tips

    Keep validation_rules_json structured as {name, expr, action}: A SQL boolean expression in expr lets your runner evaluate rules dynamically via PySpark F.expr(rule["expr"]) without changing code every time you add a check.

    Separate schema_version from rule_version: Column changes (schema_version) and business/quality rule updates (rule_version) evolve at different speeds.

    Pair with a run/audit log table: Store config_id, schema_version, rule_version, rows_read, rows_written, rows_quarantined, and status per execution so failures and volume drops are easy to debug.