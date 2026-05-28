## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-05-18 - Pre-fetch keys to avoid N+1 queries during database ingestion
**Learning:** Checking for duplicates in Python/SQLAlchemy loops by executing a `.first()` query per item causes severe N+1 query bottlenecks.
**Action:** To optimize duplicate checking during database ingestion, pre-fetch existing keys (like `sha256`) for the current partition (e.g., `case_id`) into a Python `set` for fast O(1) lookups before starting the ingestion loop.
