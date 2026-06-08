## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-05-15 - [Batch Database COUNT Queries]
**Learning:** Performing multiple `SELECT COUNT(*)` queries sequentially in the same block causes unnecessary database round trips, acting like an N+1 issue for aggregates.
**Action:** Batch multiple independent aggregations into a single database round trip by utilizing subqueries in the SELECT clause (e.g., `SELECT (SELECT COUNT(...) ...), (SELECT COUNT(...) ...)`).
