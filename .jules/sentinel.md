## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-08-03 - [Fix SQL Injection in ForensicQueries f-strings]
**Vulnerability:** SQL injection vulnerability found in `database/query_executor.py` where user inputs (`case_id`, `search_term`, etc.) were directly interpolated into SQL f-strings within the `ForensicQueries` helper methods without escaping.
**Learning:** In Python f-strings, single quotes must be explicitly escaped when dealing with user input that constructs SQL statements, especially when the API signature prevents parameterized queries or when using a raw query string.
**Prevention:** Sanitize inputs internally (e.g., `val.replace("'", "''")`) before f-string interpolation when modifying an exported API's signature to use parameters isn't possible.
