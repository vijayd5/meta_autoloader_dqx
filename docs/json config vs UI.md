# What Each Config JSON Represents in the UI

### Each file has three parts that map directly to settings in Jobs & Pipelines → Jobs:   
### 
### name: The Job name in the Jobs UI (for example, sdp_bronze_raw_trips_job).   
### 
### tasks (pipeline_task): A task whose Type is set to Pipeline, pointing to a specific Pipeline (pipeline_id) with full_refresh off by default (false).   
### 
### parameters: Job-level parameters (pipeline.catalog and pipeline.target_table) that your SDP Python notebooks read via spark.conf.get(...).   