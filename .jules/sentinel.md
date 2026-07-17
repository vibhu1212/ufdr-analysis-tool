## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-23 - Fix SQL Injection Bypass in SQL Validator
**Vulnerability:** The SQL Validator relied on naive string stripping and semicolon counting (`count(';')`) to detect multiple statements. This fails to detect multiple valid SQL statements separated by semicolons (e.g., `SELECT * FROM a; SELECT * FROM b`), allowing SQL injection bypass.
**Learning:** Never rely on simple string manipulation to parse or validate complex languages like SQL. Naive checks are easily bypassed by edge cases or slightly varying syntax.
**Prevention:** Always use an established parser (like `sqlparse.parse(sql)`) to deeply understand and validate the syntactic structure of SQL queries before execution.
