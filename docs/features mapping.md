%md
#dynamic_autoloader features mapping

## ###Layer-by-Layer Summary of What Matters Most

### ##Bronze (medallion_layer = 'BRONZE'): 
Focuses on ingestion and raw capture—source_path, file_format, schema_location, checkpoint_location, loader_options_json, schema_mode, schema_evolution_mode, not_null_cols, validation_rules_json (usually drop or quarantine), quarantine_table, and table_properties.   

### ##Silver (medallion_layer = 'SILVER'): 
Focuses on cleansing, entity keys, and history—source_table, unique_key_cols / primary_key_cols, sequence_by_col, scd_type (SCD1 vs. SCD2), scd_tracked_cols, soft_delete_expr, validation_rules_json, and quarantine_table.   

### ##Gold (medallion_layer = 'GOLD'):
Focuses on serving and strict SLA/quality gates—source_table, pipeline_type (MATERIALIZED_VIEW or BATCH_MERGE), partition_cols, validation_rules_json (especially action = "fail" assertions), table_properties, and custom_props.   