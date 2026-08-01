## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-08 - [Optimize Media Batch Ingestion]
**Learning:** Using `session.add()` inside a loop along with N+1 SELECT queries for duplicate checks in `database/jsonl_to_sql.py` causes massive slowdowns during large media ingestions.
**Action:** Implemented a chunked buffer strategy (size 400) with a single `IN` clause to pre-fetch duplicates, followed by `session.bulk_save_objects()`. This pattern dramatically reduces latency (e.g. from ~2s to ~0.05s for 2000 records). Always prefer chunked bulk inserts and batched pre-fetch queries over loop-based ORM additions.
