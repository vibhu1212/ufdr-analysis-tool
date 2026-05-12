## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-05-18 - [Optimize Pandas Aggregation with 'nunique']
**Learning:** During graph analysis report generation in `visualization/graph_export.py`, aggregating unique elements in a Pandas DataFrame using a Python lambda `lambda x: len(set(x))` was forcing Pandas to fall back to a slow Python loop for every group. This was a severe bottleneck for large datasets.
**Action:** Replaced the lambda function with the native Pandas string identifier `'nunique'`. This simple change enables Pandas to use its optimized Cython backend, yielding massive speedups on large data structures. Always prefer native string functions over lambdas inside `agg()`.
