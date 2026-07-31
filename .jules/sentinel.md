## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).
## 2026-07-31 - [Fix SQL Injection in ForensicQueries]
**Vulnerability:** SQL injection vulnerability in database/query_executor.py via f-string interpolation of case_id, suffix, prefix, and search_term.
**Learning:** Hardcoded queries inside exported APIs like ForensicQueries might contain raw f-strings combining user input. While modifying signatures could break things, escaping inputs via `replace("'", "''")` safely stops injection.
**Prevention:** Sanitize inputs aggressively or use parameterized queries natively before dropping input into f-strings, especially in utility classes exposed to UI/API.
