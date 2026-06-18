## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-25 - [SQL Injection via unescaped dynamic table names]
**Vulnerability:** Found unescaped table names being used directly in f-strings for SQL queries like `PRAGMA table_info({table})` and `SELECT * FROM {table}` in `frontend/components/ufdr_upload_component.py`. The `table` variable was derived from `SELECT name FROM sqlite_master WHERE type='table'` which might be controlled by an attacker uploading a malicious SQLite database file inside the UFDR archive, enabling SQL injection/RCE.
**Learning:** SQLite object names (like tables and columns) must be escaped with double quotes and internal double quotes must be doubled (e.g. `table.replace('"', '""')`) to safely use them dynamically.
**Prevention:** Avoid dynamic table names if possible. If required, securely escape them using `"{safe_name}"` and replacing `"` with `""`. Never use `isidentifier()` to validate them, as SQLite allows valid tables that aren't valid Python identifiers.
