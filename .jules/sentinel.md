## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-25 - [Prevent XXE vulnerabilities in XML Parsing]
**Vulnerability:** Standard `xml.etree.ElementTree` is vulnerable to XXE (XML External Entity) attacks, and `lxml.etree.iterparse` allows network access by default, which can lead to SSRF and remote XXE when parsing untrusted UFDR files.
**Learning:** When building forensic tools, always assume evidence files (like UFDR XMLs) are potentially untrusted or malicious. Standard XML parsers can be exploited via XXE to read local files or perform SSRF.
**Prevention:** Use `defusedxml.ElementTree` instead of `xml.etree.ElementTree`. For memory-efficient `lxml.etree.iterparse`, always configure it safely by passing `no_network=True` (and avoiding `resolve_entities=False` for iterparse which causes a TypeError).
