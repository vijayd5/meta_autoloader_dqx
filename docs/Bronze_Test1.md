%md
##base point => /Volumes/transportation/bronze/_checkpoints/raw_trips

###TEST 1 - source files at /Volumes/transportation/bronze/raw_files 

**output table =  transportation.bronze.raw_trips (with 150025 rows)**
SELECT
  COUNT(*) AS total_rows,
  COUNT(DISTINCT _source_file) AS distinct_files,
  COUNT_IF(_rescued_data IS NOT NULL) AS rescued_rows
FROM transportation.bronze.raw_trips;

- **additional columns** in the output target delta table raw_trips _rule_version=1.0 _schema_version=1.0 rescued_data =null source file ingested_at ingested_date
- *file count** in the source "/Volumes/transportation/bronze/raw_files/trips/"  -> 185 (refer CLI command running)
-  **inferschema** at "/Volumes/transportation/bronze/_schemas/raw_trips"	yes
- **check point** files present @ /Volumes/transportation/bronze/_checkpoints/raw_trips/raw_trips/valid has 3 folder commits , offset, sources & metadata file
- **check point** for quarantine @ /Volumes/transportation/bronze/_checkpoints/raw_trips/raw_trips/quarantine has 3 folder commit, offset, sources & metadata file
- **loader option run** = {"header": "true", "cloudFiles.inferColumnTypes": "true"}, schema mode = rescue, schema evolution mode = addNewColumns, 
- **validation rules** = [{"name": "positive_fare", "expr": "CAST(fare_amount AS DOUBLE) >= 0", "action": "quarantine"}]
- transportation.bronze.quarantine_raw_trips is the table for quarantine which is not present since there is no invalid rows...
**- final tally through**
- SELECT 'valid_total' AS metric, COUNT(*) AS row_count
FROM transportation.bronze.raw_trips
UNION ALL
SELECT 'quarantine_total' AS metric, COUNT(*) AS row_count
FROM transportation.bronze.quarantine_raw_trips
UNION ALL
SELECT 'valid_rescued' AS metric, COUNT_IF(_rescued_data IS NOT NULL) AS row_count
FROM transportation.bronze.raw_trips
UNION ALL
SELECT 'quarantine_rescued' AS metric, COUNT_IF(_rescued_data IS NOT NULL) AS row_count
FROM transportation.bronze.quarantine_raw_trips;

**running CLI**
Open Command Prompt and Install the CLI
Open Windows **Command Prompt** (`Win + R` → type `cmd` → Enter) and install the Databricks CLI using `winget` (or `curl`):
```bat
winget install Databricks.DatabricksCLI

databricks -v

C:\Users\Roshini>databricks fs ls dbfs:/Volumes/transportation/bronze/raw_files/trips  --profile transportation | find /c /v ""
185

below not successful, as we didnt use the file to write the delta, but the used dlt to write the delta
python -c "from pyspark.sql import SparkSession; spark = SparkSession.builder.getOrCreate(); v = spark.read.format('delta').load('/Volumes/transportation/bronze/raw_trips/raw_trips/valid').count(); q = spark.read.format('delta').load('/Volumes/transportation/bronze/raw_trips/raw_trips/quarantine').count(); print(f'valid={v}, quarantine={q}')"

####1) upcoming files will be loadded in append mode in the target table

####2) throw negative fared rows to qurantine...

####3) even duplicates files or rows it will load as it is?

####4) if new column added in the file, then it will be present in _rescued_data

####this is the core of pending case to test