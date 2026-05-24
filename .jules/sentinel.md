## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## $(date +%Y-%m-%d) - Prevent SQL Injection via Dynamic SQLite Table/Column Names
**Vulnerability:** Dynamic table and column names obtained from user-uploaded UFDR databases were directly interpolated into SQL statements (e.g., `PRAGMA table_info({table})` and `INSERT INTO {table}`) in `frontend/components/ufdr_upload_component.py`, creating a critical SQL injection vulnerability.
**Learning:** SQLite identifiers (like table or column names) cannot be parameterized using standard `?` syntax. Using string interpolation without escaping allows attackers to execute arbitrary SQL commands if they craft malicious table names in the uploaded database.
**Prevention:** To safely use dynamic identifiers in SQLite, they must be properly escaped by replacing double quotes with two double quotes (`str.replace('"', '""')`) and wrapping the entire identifier in double quotes (`f'"{safe_name}"'`). Never trust schema names from untrusted database files.
