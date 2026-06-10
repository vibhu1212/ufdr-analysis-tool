## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-06-10 - Batching Database Count Queries
**Learning:** Multiple independent `SELECT COUNT(*)` queries sequentially executed add significant database round-trip latency.
**Action:** Batch multiple `COUNT` queries into a single SQL statement using subqueries in the `SELECT` clause (e.g. `SELECT (SELECT COUNT(*)...), (SELECT COUNT(*)...)`) to optimize execution overhead.
