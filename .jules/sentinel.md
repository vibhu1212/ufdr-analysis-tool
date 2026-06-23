## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-03-08 - [Avoid XXE via insecure XML parsing]
**Vulnerability:** Found insecure `xml.etree.ElementTree` and `lxml.etree` being used to parse external XML files (like UFDR reports). This is a critical XML External Entity (XXE) vulnerability which allows an attacker to read local files, execute Server-Side Request Forgery (SSRF), or cause Denial of Service (Billion Laughs) via malicious XML payloads.
**Learning:** Standard library XML parsers in Python are vulnerable to XXE by default.
**Prevention:** Always use safe libraries like `defusedxml` when parsing untrusted XML data to prevent entity expansion attacks, or securely configure `lxml` with `resolve_entities=False, no_network=True`.
