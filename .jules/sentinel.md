## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-03-03 - [SQL Injection in f-string formatted queries]
**Vulnerability:** Found SQL injection vulnerabilities in `database/query_executor.py` and `rag/report_generator.py` where user inputs were directly interpolated into SQL f-strings without proper escaping or parameterization. This is a critical vulnerability.
**Learning:** Even internal helper methods must sanitize inputs if they are not using parameterized queries (e.g. SQLite's `?` syntax). In cases where table names cannot be parameterized, they must be safely escaped using double quotes (`"`). For values, single quotes (`'`) must be escaped by doubling them (`''`).
**Prevention:** Always use parameterized queries when possible. When dealing with dynamic table/column names, use safe escaping techniques such as `.replace("'", "''")` and `.replace('"', '""')`.
