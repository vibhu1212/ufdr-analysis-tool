## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-24 - [Avoid hardcoded secrets in installation scripts]
**Vulnerability:** Found `NEO4J_PASSWORD=password123` hardcoded in `install/install_linux.sh` and `install/install_windows.ps1`. This is a critical security vulnerability as it provisions database access with known, predictable default credentials.
**Learning:** Default, hardcoded credentials in deployment and setup scripts represent an initial access vector if left unchanged in production. Secrets must always be dynamically generated or explicitly provided by the user.
**Prevention:** Generate secure random credentials at installation time (e.g., via `/dev/urandom` in Bash or `Get-Random` in PowerShell) and interpolate them into configuration files dynamically instead of hardcoding values.
