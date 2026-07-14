## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-18 - Fix XXE in XML Parsers
**Vulnerability:** The application was using vulnerable standard library `xml.etree.ElementTree` and `lxml.etree` for parsing untrusted XML files, making it susceptible to XML External Entity (XXE) injection.
**Learning:** The native `lxml.etree` iterparse requires the explicit `no_network=True` flag but does not accept `resolve_entities=False`. Standard library `xml.etree` provides no easy defense and should be replaced with `defusedxml`.
**Prevention:** Always use `defusedxml` when parsing external XML documents, and securely configure `lxml`'s parser when utilizing features not fully covered by `defusedxml`.
