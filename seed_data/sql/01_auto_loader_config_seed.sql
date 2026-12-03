-- Seed: transportation.meta.auto_loader_config (3 config rows)
CREATE TABLE IF NOT EXISTS transportation.meta.auto_loader_config (
  config_id STRING, target_catalog STRING, target_schema STRING, target_table STRING,
  medallion_layer STRING, pipeline_type STRING, is_enabled BOOLEAN, priority_order INT,
  source_type STRING, source_path STRING, source_table STRING, file_format STRING,
  schema_location STRING, checkpoint_location STRING, loader_options_json STRING,
  schema_mode STRING, schema_evolution_mode STRING, expected_schema_json STRING,
  schema_version STRING, rule_version STRING, primary_key_cols ARRAY<STRING>,
  partition_cols ARRAY<STRING>, not_null_cols ARRAY<STRING>, unique_key_cols ARRAY<STRING>,
  validation_rules_json STRING, quarantine_table STRING, scd_type STRING, sequence_by_col STRING,
  scd_tracked_cols ARRAY<STRING>, effective_start_col STRING, effective_end_col STRING,
  is_current_col STRING, soft_delete_expr STRING, table_properties MAP<STRING,STRING>,
  custom_props MAP<STRING,STRING>, created_by STRING, created_at TIMESTAMP, updated_at TIMESTAMP,
  soft_hammer_metric STRING, soft_hammer_min_value DOUBLE, soft_hammer_coalesce_json STRING,
  match_keys_soft_hammer STRING, soft_hammer_flag BOOLEAN
);

INSERT INTO transportation.meta.auto_loader_config VALUES
('cfg_trips_bronze_v1','transportation','bronze','raw_trips','BRONZE','STREAMING_TABLE',true,1,'VOLUME_FILES','/Volumes/transportation/bronze/raw_files/trips/',NULL,'csv','/Volumes/transportation/bronze/_schemas/raw_trips','/Volumes/transportation/bronze/_checkpoints/raw_trips','{"header": "true", "cloudFiles.inferColumnTypes": "true"}','rescue','addNewColumns',NULL,'v1.0','v1.0',ARRAY('trip_id'),ARRAY('ingestion_date'),ARRAY('trip_id','fare_amount'),ARRAY('trip_id'),'[{"name": "positive_fare", "expr": "CAST(fare_amount AS DOUBLE) >= 0", "action": "quarantine"}]','transportation.bronze.quarantine_raw_trips','NONE','ingestion_ts',NULL,NULL,NULL,NULL,NULL,MAP('delta.autoOptimize.optimizeWrite','true','delta.autoOptimize.autoCompact','true'),MAP('source_system','dispatch_feed','region_format','IN_METRO'),'pipeline_admin',TIMESTAMP'2026-11-28 16:08:06.549',TIMESTAMP'2026-11-29 14:06:10.016','fare_amount',0.0,'{"fare_amount": ["fare_amount"]}','["trip_id","_source_file","_ingested_at","_rescued_data"]',true),
('cfg_drivers_silver_v1','transportation','silver','dim_drivers','SILVER','BATCH_MERGE',true,2,'DELTA_TABLE',NULL,'transportation.bronze.raw_drivers',NULL,NULL,'/Volumes/transportation/silver/_checkpoints/dim_drivers',NULL,'addNewColumns','addNewColumns',NULL,'v1.0','v1.2',ARRAY('driver_sk'),ARRAY('city'),ARRAY('driver_id','license_plate','updated_at'),ARRAY('driver_id'),'[{"name": "valid_plate", "expr": "license_plate IS NOT NULL AND length(trim(license_plate)) >= 6", "action": "quarantine"}]','transportation.silver.quarantine_dim_drivers','SCD2','updated_at',ARRAY('city','license_plate','vehicle_category','status'),'effective_from','effective_to','is_current','is_deleted = true',MAP('delta.enableChangeDataFeed','true'),MAP('domain','fleet_management'),'pipeline_admin',TIMESTAMP'2026-11-28 16:08:06.549',TIMESTAMP'2026-11-28 16:08:06.549',NULL,NULL,NULL,NULL,NULL),
('cfg_city_kpis_gold_v1','transportation','gold','city_daily_kpis','GOLD','MATERIALIZED_VIEW',true,3,'DELTA_TABLE',NULL,'transportation.silver.fact_trips',NULL,NULL,NULL,NULL,'none','none',NULL,'v1.0','v1.0',ARRAY('trip_date','city'),ARRAY('trip_date'),ARRAY('trip_date','city','total_trips','gross_revenue'),ARRAY('trip_date','city'),'[{"name": "non_negative_revenue", "expr": "gross_revenue >= 0", "action": "fail"}]',NULL,'SCD1','trip_date',NULL,NULL,NULL,NULL,NULL,MAP('delta.autoOptimize.optimizeWrite','true'),MAP('sla_hours','2','consumer','exec_dashboard'),'pipeline_admin',TIMESTAMP'2026-11-28 16:08:06.549',TIMESTAMP'2026-11-28 16:08:06.549',NULL,NULL,NULL,NULL,NULL);
