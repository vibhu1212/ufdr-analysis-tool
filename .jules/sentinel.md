## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-07-25 - Fix SQL Injection in ForensicQueries
**Vulnerability:** Methods in `ForensicQueries` constructed raw SQL strings using f-strings with untrusted input (e.g. `case_id`, `search_term`), and passed them to `QueryExecutor.execute()`. This creates a critical SQL injection vulnerability if the inputs contain unescaped quotes.
**Learning:** The previous implementation solely relied on `SQLValidator` to sanitize query contents. While useful, static validation and string manipulation is an inadequate defense against advanced injection attacks, and `QueryExecutor` did not support passing prepared statement parameters to SQLAlchemy.
**Prevention:** Always ensure core execution layers (like `QueryExecutor.execute()`) support parameterized queries (`session.execute(text(sql), params)`). Construct `sql` strings using placeholders (`:param_name`) instead of string interpolation for user data.
