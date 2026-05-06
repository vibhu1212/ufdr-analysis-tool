## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-02-12 - Hardcoded Database Credentials in Install Scripts
**Vulnerability:** Hardcoded database passwords (`NEO4J_PASSWORD=password123`) were written to `.env` files by the Windows and Linux installation scripts, exposing the credentials to anyone who has access to the installed files.
**Learning:** Hardcoded credentials are a common vulnerability in deployment/installation scripts where default passwords are used for convenience but can compromise the security of the deployed system.
**Prevention:** Avoid hardcoding credentials. Instead, use cryptographically secure random number generators (e.g., `/dev/urandom` in Linux, `Get-Random` in PowerShell) during the installation process to generate unique, secure credentials for the target environment and write those dynamically to configuration files.
