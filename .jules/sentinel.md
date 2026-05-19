## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).
## 2024-05-24 - [SQL Injection in f-string query builders]
**Vulnerability:** Found SQL injection vulnerability in `database/query_executor.py` within `ForensicQueries` where raw f-strings were used to build SQL queries with unsanitized parameters (e.g. `case_id`, `suffix`).
**Learning:** Even though queries are validated by `SQLValidator` later in the pipeline, building queries via string concatenation allows SQL injection to bypass validation (e.g., using `1' OR 1=1` within allowed operations).
**Prevention:** Avoid f-strings for SQL variables. If parameterized queries cannot be used by the executor interface directly, inputs must be strictly sanitized by escaping quotes (`.replace("'", "''")`) to prevent breaking out of string literals.
