## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-07 - [Optimize Streamlit Database Reads]
**Learning:** When applying Streamlit's `@st.cache_data` to database read functions (like `get_case_list`), newly ingested data or user uploads will not appear in the UI until the cache expires. A long TTL introduces a functional regression by hiding uploads.
**Action:** Always use a very short TTL (e.g., `ttl=2`) for frequently called, read-heavy database functions in Streamlit to balance component render performance with near-instant data freshness.
