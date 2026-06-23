## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-07 - [Streamlit Database Cache Invalidation]
**Learning:** When applying Streamlit's `@st.cache_data` with a Time-To-Live (TTL) to database read functions like `get_case_list`, be aware of the cache invalidation edge case: newly ingested data or uploaded cases will not appear in the UI until the cache expires. A long TTL (e.g., 300s) introduces a major functional regression by hiding user uploads.
**Action:** Always use a very short TTL (e.g., `ttl=2`) for frequently called, read-heavy database functions to prevent redundant in-process SQLite queries on every component re-render, while maintaining near-instant UX data freshness.
