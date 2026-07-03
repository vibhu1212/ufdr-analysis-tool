## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-07-03 - [Optimize Database Queries in Streamlit Components]
**Learning:** When frequently re-rendering components in Streamlit, performing repetitive database calls (like fetching case lists and statistics) on each render causes unnecessary overhead.
**Action:** Applied `@st.cache_data(ttl=2)` to `get_case_list` and `get_case_statistics` functions to cache query results for a short period. This dramatically speeds up page loads by reducing redundant database queries while keeping the UI fresh during database updates.
