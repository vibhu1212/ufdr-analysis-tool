## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-07 - [Optimize Pandas Unique Aggregations]
**Learning:** In modules performing data aggregation (e.g., `visualization/anomaly_detection_viz.py` and `visualization/graph_export.py`), using custom `lambda` functions for calculating unique counts (e.g., `lambda x: len(set(x))` or lambda set unions) severely bottlenecks Pandas groupby operations.
**Action:** Replace `lambda x: len(set(x))` directly with the highly optimized native Pandas string aggregation `'nunique'`. For unions across columns, construct a stacked DataFrame via `pd.concat` and then apply `.nunique()`, which is an order of magnitude faster on large DataFrames.
