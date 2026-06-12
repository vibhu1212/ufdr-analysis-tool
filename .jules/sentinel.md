## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-18 - Fix SQL injection in ForensicQueries
**Vulnerability:** `ForensicQueries` methods vulnerable to SQL Injection due to string formatting interpolation without escaping single quotes, leading to bypasses in `SQLValidator`.
**Learning:** `SQLValidator` keyword filtering can be bypassed by breaking out of string context (`' OR '1'='1`) into valid query structures on allowed tables.
**Prevention:** Always properly sanitize variables by escaping quotes when interpolating into strings for SQL execution, or use parameterized queries.
