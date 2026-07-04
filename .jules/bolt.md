## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.
## 2025-05-24 - Streamlit Database Query Optimization
**Learning:** Repeated read-heavy database functions (e.g. get_case_list, get_case_statistics) run continuously on every component interaction since Streamlit reruns the entire script, negatively affecting performance.
**Action:** Apply @st.cache_data(ttl=2) to frequently called, read-heavy SQLite database query functions to eliminate redundant reads while maintaining near-instant UX data freshness.
