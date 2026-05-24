## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-05-24 - Pandas Aggregation Optimization
**Learning:** Using lambda functions with `set()` for unique counting in pandas `groupby` (e.g. `lambda x: len(set(x))`) is significantly slower (up to 5x) than pandas native `'nunique'` string identifier. For multi-column unique counts (e.g., union of two columns), using `pd.concat()` followed by `.groupby().nunique()` provides a measurable speedup over `lambda x: len(set(x['col1']) | set(x['col2']))`.
**Action:** Always prefer native pandas aggregation identifiers like `'nunique'` over custom lambda functions for performance. Use `pd.concat()` for multi-column unique counts when performance is critical.
