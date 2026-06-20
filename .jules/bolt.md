## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-07 - [Optimize Streamlit Database Reads]
**Learning:** Streamlit's execution model reruns the entire script on every user interaction, causing frequent, redundant read operations to the SQLite database for un-cached functions like `get_case_list` and `get_case_statistics`.
**Action:** Apply `@st.cache_data(ttl=2)` to frequently called, read-heavy database functions in the Streamlit frontend. This drastically reduces redundant SQLite queries while the short 2-second TTL ensures new data (like newly uploaded cases) isn't hidden by cache invalidation issues.
