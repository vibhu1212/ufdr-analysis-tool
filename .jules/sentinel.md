## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-27 - Fix SQL Injection in f-string formatted queries
**Vulnerability:** SQL injection vulnerabilities existed in `ForensicQueries` methods due to raw f-string formatting with unsanitized user inputs (`case_id`, `search_term`, etc.).
**Learning:** Due to interface constraints where parameterized queries are not feasible (the `QueryExecutor` expects raw SQL string), user inputs passed into f-string templates were vulnerable to string literal breakout attacks (e.g. `case_id = "' OR 1=1 --"`).
**Prevention:** Always sanitize dynamically evaluated string literals via `str.replace("'", "''")` when true parameterization isn't available to prevent SQL injection in SQLite/SQL syntax.
