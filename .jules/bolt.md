## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-07 - [Optimize Media Batch Inserts in JSONL]
**Learning:** In `database/jsonl_to_sql.py` the `_ingest_media` method iteratively fetched duplicates using `.filter_by(sha256).first()`, triggering N+1 queries. We solved this by chunking (size 400), batch accumulating, and pre-fetching existing hashes with an `.in_()` query to avoid hitting the SQLite parameter limit.
**Action:** When ingesting media, always accumulate the stream into chunks and use a batch IN clause for duplicates to avoid catastrophic N+1 query patterns.
