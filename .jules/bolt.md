## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2026-06-26 - [Optimize Streamlit Re-renders with Caching]
**Learning:** Frequently called database functions like `get_case_list` and `get_case_statistics` in `frontend/app.py` execute synchronous SQLite queries on every React component re-render in Streamlit, causing significant UI sluggishness.
**Action:** Applied `@st.cache_data(ttl=2)` to these read-heavy functions. The short TTL of 2 seconds prevents redundant in-process database calls while ensuring the UI stays fresh after new case uploads or analysis.
