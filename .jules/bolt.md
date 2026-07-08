## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-07-08 - [Optimize Streamlit Component Re-renders]
**Learning:** In Streamlit applications, frequent re-renders can trigger redundant database queries (like `get_case_list` or `get_case_statistics`), causing significant performance degradation, especially with SQLite in-process queries.
**Action:** Apply `@st.cache_data` with a short Time-To-Live (TTL), such as `ttl=2`, to read-heavy database functions. This avoids redundant queries during fast UI re-renders while keeping the data sufficiently fresh for the user. Always check if a function is called multiple times per render cycle and can benefit from short-lived caching.
