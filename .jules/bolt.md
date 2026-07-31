## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-03-01 - Bulk Save Objects for JSONL Ingestion
**Learning:** Database ingestion performance degrades significantly when executing `session.add()` individually in a loop over large JSONL files, due to SQLAlchemy's unit-of-work tracking overhead. This codebase's architecture frequently processes large files (e.g., `messages.jsonl`), exposing this bottleneck.
**Action:** Always refactor chunked data ingestion loops to accumulate ORM objects in memory and insert them using `session.bulk_save_objects(chunk)` to bypass the unit-of-work tracker and improve throughput.
