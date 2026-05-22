## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).
## 2024-05-22 - SQL Injection in Dynamic SQLite Identifiers
**Vulnerability:** SQL Injection via untrusted UFDR database table names in `frontend/components/ufdr_upload_component.py`.
**Learning:** Python's `str.isidentifier()` rejects valid SQLite table names (e.g., those starting with numbers or containing spaces), leading to functional regressions if used for sanitization.
**Prevention:** When dealing with dynamic table/column names in SQLite that cannot be parameterized, safely escape double quotes (`str.replace('"', '""')`) and wrap the identifier in double quotes (`f'"{safe_name}"'`) instead of dropping tables based on strict Python regex rules.
