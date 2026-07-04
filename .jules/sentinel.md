## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-07-04 - Fix XXE vulnerability in lxml.etree.iterparse
**Vulnerability:** UFDR parser was vulnerable to XML External Entity (XXE) attacks because `lxml.etree.iterparse` was used without disabling entity resolution or network access.
**Learning:** While `defusedxml` is the standard defense against XXE, it lacks lxml-specific methods like `getprevious()` and `getparent()`. When retaining `lxml.etree.iterparse()`, standard global parser configurations do not apply.
**Prevention:** Explicitly pass `resolve_entities=False, no_network=True` as keyword arguments to `lxml.etree.iterparse()` when parsing untrusted XML data.
