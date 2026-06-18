## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2025-04-07 - [Optimize Streamlit Database Reads]
**Learning:** In a Streamlit application, without caching, database read queries inside component functions execute on *every* component re-render since Streamlit re-runs the entire script on interaction.
**Action:** Applied `@st.cache_data(ttl=300)` to the `get_case_list` and `get_case_statistics` read functions. The Time-To-Live (TTL) is crucial so the cache invalidates periodically allowing new uploads to appear. Next time, always cache expensive read operations in Streamlit while balancing cache invalidation needs.
