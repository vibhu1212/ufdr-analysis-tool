## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-28 - [Prevent SQL injection in f-strings]
**Vulnerability:** Found critical SQL injection vulnerability in `database/query_executor.py` where user inputs (such as `case_id`, `search_term`, etc.) were directly interpolated into SQL queries inside f-strings within `ForensicQueries` methods.
**Learning:** Even when building predefined queries via f-strings, direct interpolation of unsanitized inputs allows an attacker to break out of string literals by supplying a single quote.
**Prevention:** Explicitly escape single quotes in string variables (e.g., `safe_val = val.replace("'", "''")`) before interpolating them into SQL f-strings to neutralize SQL injection attempts if parametrized queries cannot be used.
