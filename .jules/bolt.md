## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-07-25 - [Batch inserts for DB operations]
**Learning:** The application had an N+1 performance bottleneck during parsing and storing results in `parser/advanced_ufdr_parser.py` because it was iterating over data arrays and running individual `cursor.execute` `INSERT` statements.
**Action:** Replaced N+1 row-by-row inserts with bulk `cursor.executemany` which allows SQLite to process all records in a single operation, avoiding statement parsing and context switching overhead. Always use `executemany` for batch storage.
