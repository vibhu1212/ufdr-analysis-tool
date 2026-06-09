## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-24 - [SQLite Dynamic Table Name Injection]
**Vulnerability:** SQL injection vulnerability found in `frontend/components/ufdr_upload_component.py` and `rag/report_generator.py` due to string interpolation of table names in `cursor.execute()`.
**Learning:** SQLite does not support parameterized queries for table or column names, leading to string concatenation/interpolation which is vulnerable if not sanitized properly. Validation with `.isidentifier()` is insufficient for SQLite identifiers.
**Prevention:** Prevent SQL injection by safely escaping double quotes (`str.replace('"', '""')`) and wrapping the identifier in double quotes (`f'"{safe_name}"'`).
