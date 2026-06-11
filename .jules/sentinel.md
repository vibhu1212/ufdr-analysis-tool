## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-02-26 - Prevent SQL Injection in Dynamic Table References
**Vulnerability:** String interpolation of `table` variables directly into `PRAGMA table_info`, `SELECT * FROM`, and `INSERT INTO` queries in `frontend/components/ufdr_upload_component.py` allowed SQL injection.
**Learning:** SQLite dynamic identifiers (like table or column names) cannot be parameterized with `?`. They must be explicitly escaped by doubling double quotes and wrapping the entire identifier in double quotes. Using `.isidentifier()` is insufficient for SQLite.
**Prevention:** Always escape double quotes and wrap dynamic table/column names in double quotes (`f'"{safe_name}"'`) when constructing SQL queries for identifiers.
