## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-05-18 - [Optimize JSONL to SQL Media Ingestion]
**Learning:** Found another N+1 database bottleneck during media ingestion in `database/jsonl_to_sql.py`. The `_add_media` method ran a `SELECT` query to check for duplicate `sha256` hashes for every single row.
**Action:** Implemented a batch pre-fetch strategy inside `_ingest_media`, chunking records by 400 and querying existing hashes with an `.in_()` clause. Passed `skip_check=True` to `_add_media` to bypass individual checks. This confirms that bulk ingestion scripts must always avoid row-by-row queries.
