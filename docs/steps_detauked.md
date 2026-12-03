# Step-by-Step: Linking the 3 Configs in the Databricks UI

## 1.Create the Three SDP Pipelines First:
###     Prerequisite before creating tasks.
    **In the Databricks sidebar, go to Jobs & Pipelines → Pipelines and create three pipelines using the notebooks from your ZIPs: one for Bronze (01_bronze_sdp.py), one for Silver (02_silver_sdp.py), and one for Gold (03_gold_sdp.py). 
    Copy each pipeline's Pipeline ID from its details or URL so you can select or reference the right pipeline per layer.
    Verification: All three pipelines appear in Pipelines with valid Pipeline IDs and point to your target Unity Catalog.**

### 2.Create the Workflow Job and Set Job Parameters:
    From job_*_config.json parameters.Go to Jobs & Pipelines → Jobs and click Create job (or open an existing job to edit). 
    Set the job name (matching name in your config JSON, or your own name), and under Job parameters / Parameters, add:pipeline.catalog = transportationpipeline.target_table = your target table name (such as raw_trips, dim_drivers, or city_daily_kpis)
    Verification: Both pipeline.catalog and pipeline.target_table appear in the job's parameter list with their default values saved.

### 3.Add and Link the Bronze, Silver, and Gold Pipeline Tasks:
    Maps job_bronze_config.json, job_silver_config.json, and job_gold_config.json.
    
    Add three tasks to the job:
    Bronze task (run_bronze_sdp): 
        Set task Type to Pipeline and select your Bronze pipeline (the pipeline corresponding to <YOUR_BRONZE_PIPELINE_ID> in job_bronze_config.json).
    Silver task (run_silver_sdp):     
        Set task Type to Pipeline, select your Silver pipeline (<YOUR_SILVER_PIPELINE_ID> from job_silver_config.json), and set Depends on to run_bronze_sdp.
    Gold task (run_gold_sdp): Set task Type to Pipeline, select your Gold pipeline (<YOUR_GOLD_PIPELINE_ID> from job_gold_config.json), and set Depends on to run_silver_sdp.
Verification: The task graph shows run_bronze_sdp → run_silver_sdp → run_gold_sdp with no unconfigured pipeline dropdowns.