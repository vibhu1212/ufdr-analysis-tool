## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-05-24 - SQL Injection in Forensic Queries
**Vulnerability:** SQL injection vulnerability in `ForensicQueries` due to raw string interpolation of user inputs like `case_id` and `search_term` without proper escaping or parameterization.
**Learning:** When parameterized queries cannot be used because raw SQL strings must be passed to the `QueryExecutor`, input sanitization (escaping single quotes) is necessary to prevent injection attacks and must be applied consistently.
**Prevention:** Always escape single quotes in strings via `.replace("'", "''")` before interpolating them into SQL templates, or prefer parameterized queries where the database driver allows.
