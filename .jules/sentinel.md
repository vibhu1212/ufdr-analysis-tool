## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2026-07-12 - Prevent XXE Vulnerability in lxml.etree.iterparse
**Vulnerability:** The application was parsing external/untrusted UFDR XML files using `lxml.etree.iterparse` without disabling external entity resolution and network access, leading to a critical XXE (XML External Entity) vulnerability.
**Learning:** `lxml`'s `iterparse` method is vulnerable to XXE by default. Global parser configurations (like `ET.set_default_parser(parser)`) do not apply to `ET.iterparse()`. Also, blindly replacing `lxml` with `defusedxml` can break code that relies on `lxml`-specific methods like `getprevious()` and `getparent()`.
**Prevention:** Always explicitly pass `resolve_entities=False, no_network=True` as keyword arguments to `ET.iterparse()` when using `lxml.etree` to parse untrusted XML data.
