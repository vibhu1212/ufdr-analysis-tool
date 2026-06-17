## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-07 - [Optimize Streamlit Database Reads]
**Learning:** Streamlit re-renders components continuously, leading to redundant database queries. Applying `@st.cache_data` on functions like `get_case_list` and `get_case_statistics` prevents these redundant calls, although it introduces a known edge case where newly ingested data may not immediately appear until the cache expires.
**Action:** Added `@st.cache_data(ttl=300)` to optimize read-heavy database functions in Streamlit apps.
