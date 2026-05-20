## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-05-20 - Use native string identifier for Pandas aggregation
**Learning:** Using a custom lambda function (e.g., `lambda x: len(set(x))`) inside Pandas `.agg()` forces Pandas to drop out of its highly optimized C/Cython execution paths, incurring significant Python function call overhead for every group, resulting in slow aggregations for large datasets.
**Action:** Always prefer Pandas native string aliases (like `'nunique'`) when available inside `.agg()` calls. If calculating unique counts across multiple columns, concatenate them (using `pd.concat`) rather than using complex set comprehensions, and then apply `'nunique'`.
