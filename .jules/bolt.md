## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-06-03 - Batching Dashboard Analytics Queries
**Learning:** Sequential, independent `SELECT COUNT(*)` queries on SQLite for generating dashboard statistics (e.g. counting messages, calls, media) can introduce significant latency due to multiple round-trips. When batching them into a single query like `SELECT (SELECT COUNT(*)...), (SELECT COUNT(*)...)`, it reduces time by nearly 50% locally because SQLite executes subqueries much faster without connection overhead.
**Action:** When populating multiple statistical cards or aggregations from different tables for a single case, use subqueries within a single `SELECT` to fetch all counts in one round-trip.
