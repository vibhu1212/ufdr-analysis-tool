## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).
## 2026-05-17 - [Fix SQL injection in UFDR upload table queries]
**Vulnerability:** Found unescaped and unvalidated dynamic table names being interpolated into `PRAGMA table_info({table})` and `SELECT * FROM {table}` queries in `frontend/components/ufdr_upload_component.py`. This could allow SQL injection if an attacker uploaded a malicious database file.
**Learning:** When dealing with dynamic table or column names that cannot be parameterized in SQLite, strictly validate the names and securely escape them (e.g., using double quotes) before constructing queries.
**Prevention:** Use `.isidentifier()` validation for dynamic table names and escape using double quotes.
