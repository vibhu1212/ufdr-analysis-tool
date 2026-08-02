## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## $(date +%Y-%m-%d) - Database optimization for N+1 queries during bulk insertion
**Learning:** During bulk data ingestion, using individual `session.add()` combined with pre-insert duplicate checking leads to significant N+1 query bottlenecks and slow database inserts.
**Action:** When handling large dataset ingestions, chunk the data and batch process the deduplication using `.in_()` on the existing records, and bulk insert the filtered items using `session.bulk_save_objects()`.
