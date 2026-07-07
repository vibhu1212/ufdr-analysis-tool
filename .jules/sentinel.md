## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-07-07 - Mitigate XXE in XML Parsers
**Vulnerability:** The application parsed external UFDR XML files without disabling external entity resolution, leading to potential XML External Entity (XXE) and SSRF vulnerabilities.
**Learning:** Global parser configurations do not apply to `lxml.etree.iterparse()`. Also, blindly replacing `lxml` with `defusedxml` can break scripts relying on `lxml`-specific element methods (like `getprevious()`).
**Prevention:** Always pass `resolve_entities=False, no_network=True` explicitly to `ET.iterparse()` for `lxml`, and use `defusedxml.ElementTree` for standard library parsing of untrusted XML.
