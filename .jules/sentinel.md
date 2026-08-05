## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-18 - Fix SQL Injection in ForensicQueries
**Vulnerability:** SQL injection vulnerability existed in `ForensicQueries` due to unsanitized inputs being interpolated directly into f-string SQL queries.
**Learning:** `ForensicQueries` is an exported API, so changing its method signatures to accept parameterized arguments breaks compatibility. Therefore, inputs must be sanitized internally before f-string interpolation.
**Prevention:** Always sanitize inputs (e.g., `val.replace("'", "''")`) internally before f-string interpolation when method signatures cannot be changed to use parameterized queries.
