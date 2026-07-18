## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-07-18 - [Optimize JSONL to SQL Ingestion]
**Learning:** When inserting large numbers of records during JSON/JSONL ingestion, querying for duplicates per record causes an N+1 problem that drastically slows down SQLite inserts.
**Action:** Implemented a chunked pre-fetch strategy (chunk size < 999 to respect SQLite limits) with an intra-chunk `set` to perform O(1) duplicate checks and intra-chunk deduplication.
