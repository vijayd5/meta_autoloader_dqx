#End-to-End Silver Flow

 ##   Read & Quarantine Bad Rows: Pull Bronze records, apply metadata-driven business/data quality rules, route invalid rows to a quarantine table/path (with failure reasons), and keep only clean/valid rows for Silver processing.

##    Deduplicate: Deduplicate valid incoming records by natural/business key (biz_key) and sequence/ordering column (seq_col) so each key has one latest incoming candidate in the batch.

##    Detect Changes (Direct Columns vs. Hash):

####        Moderate/small tracked column set: Compare src.<col> vs. cur.<col> directly via .isDistinctFrom(...) across tracked columns.

####        Many business/tracked columns: Compute a row/change hash over the tracked business columns (handling NULLs consistently) and compare src._row_hash vs. cur._row_hash instead of chaining dozens of column comparisons.

##    Categorize SCD2 Rows (or Apply SCD1):

###        For SCD Type 2, split the left-joined source-vs-current (is_curr == True) records into:

####            new_or_changed: New keys (cur missing) or changed attributes (isDistinctFrom / hash mismatch) → eff_start set, eff_end = NULL, is_curr = True.

####            expired_rows: Existing active keys with a tracked change → eff_end stamped, is_curr = False.

####            unchanged_rows: Existing active keys with no tracked change in this batch → kept as-is (is_curr = True).

###    For SCD Type 1, overwrite/merge matching keys in place without keeping historical versions.

##    Assemble final_silver: Combine unchanged_rows, expired_rows, and new_or_changed (using unionByName(..., allowMissingColumns=True) if schema alignment is needed) and write to the target Silver Delta table (fq_silver).