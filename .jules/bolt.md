## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.
## 2025-02-28 - Streamlit @st.cache_data for Database Operations
**Learning:** Applying `@st.cache_data` to database read functions (`get_case_list`, `get_case_statistics`) in Streamlit prevents redundant SQLite queries on every component re-render, significantly speeding up the frontend UX.
**Action:** Always consider memoizing read-heavy database calls with a reasonable TTL (e.g., 2 seconds) in Streamlit applications.
