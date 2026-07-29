## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-24 - Fix SQL injection in ForensicQueries
**Vulnerability:** SQL injection vulnerability via f-string interpolation in `ForensicQueries` methods (e.g., `case_id='{case_id}'`), combined with `QueryExecutor.execute()` lacking parameterized query support.
**Learning:** Even internal helper methods must use properly parameterized SQL queries to prevent downstream exploitation, and base execute methods must support SQLAlchemy bind parameters.
**Prevention:** Always use parameterized SQL (`:param_name`) with a dictionary of bind values in database execution layers instead of string interpolation for user-provided parameters.
