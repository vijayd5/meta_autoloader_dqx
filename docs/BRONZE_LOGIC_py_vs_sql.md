# py is fully dynamic refers to meta_autoloader which can load any table configured, sql is hardcoded table ..

##Core flow
###Bronze Streaming Chain: raw_stream (readStream) → bronze_stage (+ ingestion/watermark columns) → bronze_checked (not_null_cols check) → split into valid_stream (passing expression rules) and quarantine_stream (quarantine_flag routed to quarantine_table via its own writeStream).

##py logic in bronze

###raw_stream is raw_data (read_stream)
###bronze_stage = raw_data + 3 ingestion_water_mark columns
###bronze_checked is water_marked is_valid_core (passing notnull cols check)
###valid_stream - passing expressions against bronze_checked
###quarantime_stream - depends on quarantine_flag , to quarantine_table (write stream)
###then the valid_stream is wrote to target_table with check_points/valid (write stream)
###alter table loops over target_table sets the delta properties
####takes 3 parameters : catalog, layer, target_table

###dbutils.widgets.text("catalog", "transportation")
###dbutils.widgets.text("layer", "BRONZE")
###dbutils.widgets.text("target_table", "raw_trips")
####as a default all the columns are read from source table

Flow Summary & Quick Polish Points

    raw_stream: Auto Loader readStream (cloudFiles) reading raw files from source_path with loader_options_json and schema options.

    bronze_stage: raw_stream enriched with ingestion/watermark metadata columns (such as _source_file, _ingested_at, and _ingestion_date, plus version tags).

    bronze_checked: bronze_stage evaluated for not_null_cols (e.g., adding/filtering on a core validity flag/condition like is_valid_core).

    valid_stream: Rows from bronze_checked passing your validation_rules_json expressions.

    quarantine_stream: Rows flagged for quarantine (quarantine_flag / failing quarantine rules), written via writeStream to quarantine_table with its own checkpoint.

    target_table write: valid_stream written via writeStream to fq_target using its own checkpoint (such as .../checkpoints/valid or checkpoint_location), followed by looping through table_properties to apply ALTER TABLE ... SET TBLPROPERTIES.