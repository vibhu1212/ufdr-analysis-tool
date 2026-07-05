## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).
## 2024-05-18 - Fix XXE in Streaming XML

**Vulnerability:** Found XML External Entity (XXE) vulnerabilities when parsing UFDR XML files using `lxml.etree.iterparse()`.
**Learning:** Using `lxml.etree` without disabling external entities (`resolve_entities=False, no_network=True`) leaves the app vulnerable to XXE. Passing keyword arguments to `ET.iterparse` is the only way to secure the streaming XML parser.
**Prevention:** Always use `resolve_entities=False, no_network=True` with `lxml.etree.iterparse()`.
