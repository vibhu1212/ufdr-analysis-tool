## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).
## 2024-05-25 - [Prevent XXE in XML parsing]
**Vulnerability:** The application used standard `xml.etree.ElementTree` without disabling external entity resolution to parse potentially untrusted XML files (e.g., UFDR reports). This exposes the application to XML External Entity (XXE) attacks.
**Learning:** `xml.etree.ElementTree` is vulnerable to XXE by default. When handling external files, always use a secure parser.
**Prevention:** Use `lxml.etree` with `XMLParser(resolve_entities=False, no_network=True)` and set it as the default parser via `ET.set_default_parser(parser)` to safely parse XML data.
