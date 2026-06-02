## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-06-02 - [Avoid File Slurping Before Chunking]
**Learning:** When trying to chunk a file to batch DB inserts in `database/jsonl_to_sql.py`, loading the entire file into an `items` list before iterating chunks via `range` causes an O(N) memory regression. This defeats the purpose of streaming file formats like JSONL.
**Action:** When streaming large files into database batches, use an explicit batch accumulator buffer (`chunk = []`), process the batch (`process_chunk(chunk)`) and reset the buffer (`chunk = []`) when the threshold is hit instead of loading all lines into memory upfront.
