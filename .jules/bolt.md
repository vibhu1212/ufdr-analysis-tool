## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-05-30 - N+1 Query Optimization in Media Ingestion
**Learning:** Checking for duplicates one by one during bulk ingestion of files with a database query causes massive N+1 query bottlenecks.
**Action:** Pre-fetch all identifying hashes into an in-memory set before insertion, reducing query operations from O(n) database calls to a single call and O(1) in-memory checks.
