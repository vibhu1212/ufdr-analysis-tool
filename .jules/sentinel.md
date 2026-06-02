## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-06-02 - [Fix SQL Injection in ForensicQueries]
**Vulnerability:** Found SQL injection vulnerabilities in `database/query_executor.py` within `ForensicQueries` where user inputs (e.g., `case_id`, `search_term`) were interpolated directly into f-string SQL queries without parameterization or escaping. `SQLValidator` did not catch string literal breakout attacks (e.g., `' OR '1'='1`).
**Learning:** Even with keyword-based or multi-statement validators, direct string interpolation for SQL queries remains inherently insecure. In environments or interfaces where parameterized queries are unavailable, input values must be defensively escaped (e.g., escaping single quotes).
**Prevention:** Always use parameterized SQL queries (e.g., `?` or `:name`). When strictly impossible due to API constraints, explicitly escape single quotes via `str.replace("'", "''")` before f-string interpolation to prevent query breakout.
