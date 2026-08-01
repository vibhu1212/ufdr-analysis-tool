## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-18 - Internal SQL Injection in Exported API via f-strings
**Vulnerability:** SQL injection vulnerability in `ForensicQueries` due to unsanitized inputs (`case_id`, `suffix`, etc.) interpolated directly into f-strings used for database querying.
**Learning:** Changing the API signature to parameterize queries directly broke backward compatibility for exported APIs. Parameterization should be the default, but if an API contract expects strings to be compiled directly into SQL, inputs must be manually sanitized using `replace("'", "''")` before f-string interpolation.
**Prevention:** Avoid using f-strings for SQL query construction. If forced by API constraints, ensure robust manual sanitization is implemented for every interpolated variable.
