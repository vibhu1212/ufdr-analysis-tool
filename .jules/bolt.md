## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-05-24 - [Optimize Frontend Case Statistics]
**Learning:** `get_case_statistics` in `frontend/app.py` previously executed 5 independent sequential queries per case selection, severely bottlenecking UI responsiveness due to multiple DB round trips.
**Action:** Always batch independent scalar queries (e.g., `SELECT COUNT(*)`, min/max aggregations) into a single query block using subqueries in the `SELECT` clause to minimize connection latency.
