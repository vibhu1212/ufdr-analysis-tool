## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-24 - SQL Injection in ForensicQueries
**Vulnerability:** SQL injection vulnerability in `database/query_executor.py` within `ForensicQueries` static methods due to unsanitized f-string interpolation of user inputs.
**Learning:** `ForensicQueries` returns raw SQL strings to be executed later, so we cannot easily parameterize the queries using standard SQL parameterization without breaking the API contract.
**Prevention:** Always sanitize inputs locally (e.g., escaping single quotes via `.replace("'", "''")`) when constructing dynamic SQL queries using string interpolation, especially when the API contract requires returning a raw SQL string.
