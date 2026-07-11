## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-07-11 - [Streamlit Database Query Caching]
**Learning:** Streamlit re-runs the entire script on every user interaction, causing read-heavy database functions (e.g., `get_case_list`, `get_case_statistics`) to execute redundantly. However, applying a long TTL (e.g., 300s) introduces a major functional regression by hiding newly uploaded cases.
**Action:** Applied `@st.cache_data(ttl=2)` to frequently called, read-heavy functions. This prevents redundant in-process SQLite queries on every component re-render while maintaining near-instant UX data freshness.
