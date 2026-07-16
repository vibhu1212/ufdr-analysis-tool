## 2025-04-07 - [Optimize Database Batch Inserts]
**Learning:** During database ingestion in `ingest/database_writer.py`, iterating over records and firing off a `SELECT` statement per record to check for duplicates created a severe N+1 problem. This slowed down ingestion significantly.
**Action:** Replaced the N+1 `SELECT` statements with a batch pre-fetch strategy. Specifically, chunked records (e.g., 400 at a time) and used an `OR` chained query to load existing keys into memory for O(1) duplicate checking. This honors the SQLite parameter limit (<999) while radically reducing the number of round trips. Next time, always avoid N+1 database operations inside iteration blocks, especially during batch operations.

## 2024-05-24 - Streamlit UI Read-heavy Function Caching
**Learning:** In Streamlit, frequently called database read functions (like `get_case_list` and `get_case_statistics`) can cause redundant in-process SQLite queries on every component re-render. Caching these with `@st.cache_data` improves UI performance. However, a long TTL (e.g., 300s) introduces a major functional regression by hiding newly ingested data or user uploads from the UI until the cache expires.
**Action:** Apply `@st.cache_data` with a very short TTL (e.g., `ttl=2`) to such database read functions. This prevents redundant queries during immediate, concurrent re-renders while maintaining near-instant UX data freshness for new uploads.

## 2024-05-24 - Database Ingestion N+1 Optimization
**Learning:** During database ingestion from streaming files like JSONL, checking for duplicates on a per-item basis using `session.query().filter_by().first()` creates a severe N+1 query performance bottleneck. However, attempting to fix this by loading the entire JSONL into memory first to perform a single batch query causes an O(N) memory regression which is problematic for large datasets.
**Action:** Use an explicit batch accumulator buffer to process the data stream in fixed chunks (e.g., chunk size < 999 to respect SQLite parameter limits). For each chunk, pre-fetch existing records using an `in_()` clause to efficiently filter duplicates without blowing up memory.

## 2024-05-24 - Database Ingestion N+1 Optimization
**Learning:** During database ingestion from streaming files like JSONL, checking for duplicates on a per-item basis using `session.query().filter_by().first()` creates a severe N+1 query performance bottleneck. However, attempting to fix this by loading the entire JSONL into memory first to perform a single batch query causes an O(N) memory regression which is problematic for large datasets.
**Action:** Use an explicit batch accumulator buffer to process the data stream in fixed chunks (e.g., chunk size < 999 to respect SQLite parameter limits). For each chunk, pre-fetch existing records using an `in_()` clause to efficiently filter duplicates without blowing up memory. Make sure to deduplicate elements in the chunk itself.
