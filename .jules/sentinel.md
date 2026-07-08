## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2025-07-08 - Fixed XXE Vulnerabilities in XML Parsers
**Vulnerability:** The application parsed external/untrusted XML files using `xml.etree.ElementTree` and `lxml.etree` without disabling external entity resolution, exposing the application to XML External Entity (XXE) attacks.
**Learning:** When using `xml.etree.ElementTree`, XXE prevention requires switching to `defusedxml.ElementTree`. For `lxml.etree`, you must explicitly configure the parser with `resolve_entities=False` and `no_network=True`. For `lxml.etree.iterparse`, these settings must also be passed directly as keyword arguments.
**Prevention:** Always use `defusedxml` for standard XML parsing. When `lxml` is required for advanced features, securely configure the parser and explicit arguments for `iterparse`.
