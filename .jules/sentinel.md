## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).
## 2024-05-24 - XML External Entity (XXE) Vulnerability Fix
**Vulnerability:** Multiple files used standard `xml.etree.ElementTree` or insecurely configured `lxml.etree` to parse XML files, exposing the application to XML External Entity (XXE) injection attacks.
**Learning:** Standard library XML parsers are vulnerable to XXE by default. However, when using `lxml.etree.iterparse`, you cannot simply substitute `defusedxml` because it lacks `lxml`-specific methods like `getprevious()` and `getparent()`.
**Prevention:** Use `defusedxml.ElementTree` for standard parsing. For `lxml.etree.iterparse`, explicitly pass `resolve_entities=False, no_network=True` directly to the `iterparse` function to prevent XXE.
