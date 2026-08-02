## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-01-20 - Fix SQL Injection in ForensicQueries
**Vulnerability:** SQL injection via string concatenation (f-strings) in `ForensicQueries` methods (e.g., `get_phone_suffix`, `get_text_search`) in `database/query_executor.py`.
**Learning:** Because `ForensicQueries` is an exported API that returns raw SQL strings, parameterizing the underlying execution method breaks backward compatibility. We had to implement internal sanitization before string interpolation.
**Prevention:** When exposing raw SQL-generating methods where parameter binding at the execution layer is impossible without breaking the API signature, manually escape dangerous characters (like single quotes) during the string interpolation phase.
