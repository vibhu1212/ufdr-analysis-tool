## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2026-07-12 - [Streamlit In-Process Query Caching]
**Learning:** Frequent Streamlit UI re-renders cause redundant in-process SQLite queries for read-heavy operations like `get_case_list` and `get_case_statistics`, leading to slow UI responsiveness.
**Action:** Applied `@st.cache_data(ttl=2)` to these database read functions to prevent redundant queries on every re-render while maintaining near-instant UX data freshness, as a long TTL (e.g., 300s) would hide recent user uploads.
