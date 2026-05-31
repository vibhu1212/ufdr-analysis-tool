## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-24 - [SQL Injection in query_executor.py via String Interpolation]
**Vulnerability:** Found `database/query_executor.py` directly interpolating user inputs into SQL queries via f-strings (e.g., `WHERE case_id='{case_id}'`) within `ForensicQueries` methods, leading to SQL Injection vulnerabilities. The existing `SQLValidator` in the module did not protect against string literal breakout SQL injections (e.g., `' OR 1=1 --`).
**Learning:** String inputs interpolated into SQL must be sanitized separately. The `SQLValidator` primarily checks for forbidden keywords and multiple statements, it does not inherently prevent SQL injection via string manipulation.
**Prevention:** When parameterized queries are not feasible due to interface constraints (e.g., passing raw SQL strings to `QueryExecutor`), prevent SQL injection by explicitly escaping single quotes in user inputs via `str.replace("'", "''")` before f-string interpolation.
