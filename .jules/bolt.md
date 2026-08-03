## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-07 - [Optimize Media Batch Inserts]
**Learning:** During database ingestion of media items, checking for duplicates with individual `.filter_by().first()` queries and adding records via individual `session.add()` inside a loop caused an N+1 query problem, slowing down bulk insertion and adding massive unit-of-work overhead from SQLAlchemy.
**Action:** Replaced individual queries and inserts with a chunked pre-fetch strategy using `.in_()` combined with intra-chunk deduplication, and used `session.bulk_save_objects()` for batch saving. Next time, always avoid N+1 queries during bulk ingest operations.
