## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-06-13 - N+1 Query Problem in Data Ingestion
**Learning:** During JSONL file ingestion, validating duplicate insertions (e.g., matching `sha256` hashes) using individual `session.query().first()` checks inside a loop causes a massive N+1 query performance bottleneck. Reading large files into memory fully before batching can also cause memory spikes.
**Action:** Always batch ingestion data streams using an accumulator array that triggers a `.in_()` clause query to pre-fetch existing keys when the array hits a chunk limit (e.g., 1000 items). This resolves both memory and query iteration bottlenecks.
