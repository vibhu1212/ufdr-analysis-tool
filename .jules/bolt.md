## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-06-14 - [Cache Read-Heavy DB Dashboard Queries]
**Learning:** During database querying in `frontend/app.py`, repetitive load on dashboard statistics generates multiple `SELECT COUNT(*)` statements per active case and triggers heavy, synchronous computations per reload.
**Action:** Adding `@st.cache_data(ttl=60)` directly onto `get_case_list` and `get_case_statistics` prevents repetitive db querying entirely, providing instant load times on re-renders for data-rich dashboards.
