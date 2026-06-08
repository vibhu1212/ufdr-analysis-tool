## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-05-24 - [SQL Injection in raw string-formatted unparameterized SQL queries]
**Vulnerability:** Found raw SQL string interpolation in `ForensicQueries` methods (`database/query_executor.py`) where user inputs like `case_id` or `search_term` were inserted into SQL query strings without sanitization. This allowed SQL injection string literal breakouts (e.g., passing `' OR '1'='1` would break the `WHERE` clause logic).
**Learning:** Even when there's an overarching SQL validator checking for forbidden keywords, string literal breakouts can still subvert query logic and access unauthorized records or bypass access controls.
**Prevention:** Prevent SQL injection by explicitly escaping single quotes in user inputs via `str.replace("'", "''")` before f-string interpolation when parameterized queries are not feasible due to interface constraints.
