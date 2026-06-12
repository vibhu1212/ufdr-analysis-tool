## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-10 - [Optimize Dashboard Statistics Queries]
**Learning:** The dashboard previously ran 4 independent `SELECT COUNT(*)` queries sequentially. Combining these into a single subquery selection (`SELECT (SELECT COUNT...), (SELECT COUNT...)`) cut database roundtrip overhead significantly. However, batching creates brittleness if tables are missing (e.g., partial UFDR extraction).
**Action:** When batching aggregate statistics across multiple tables, always wrap the batched query in a `try...except` block and include a fallback path that executes the individual queries to maintain fault tolerance.
