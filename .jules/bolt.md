## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-06-21 - [Optimize Streamlit Database Read Heavy Functions]
**Learning:** Frequently called database retrieval functions (like `get_case_list` and `get_case_statistics`) execute redundantly on almost every component render or interaction in Streamlit due to its top-to-bottom execution model, introducing significant database access latency even for tiny in-memory DBs like SQLite.
**Action:** Apply `@st.cache_data` with a short time-to-live (`ttl=2`) to these frequently polled read functions. This avoids redundant queries during rapid successive UI re-renders while keeping data acceptably real-time.
