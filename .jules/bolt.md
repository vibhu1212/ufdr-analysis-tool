## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-06-01 - [Batch Database Counts with Subqueries]
**Learning:** In the frontend, loading case statistics sequentially executing multiple independent scalar `SELECT COUNT(*)` queries introduces N+1 database round-trip overhead.
**Action:** Replaced sequential scalar queries with a single batched query using subqueries in the `SELECT` clause (e.g., `SELECT (SELECT COUNT(*) ...), (SELECT COUNT(*) ...)`). This technique reduces overhead significantly and applies not just to batched iterations but also to fetching multi-metric dashboards. Next time, always batch independent count queries fetching statistics for a unified view.
