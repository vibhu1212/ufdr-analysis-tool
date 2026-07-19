## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-24 - [Avoid XXE via xml.etree.ElementTree and lxml.etree]
**Vulnerability:** Found multiple instances where `xml.etree.ElementTree` and `lxml.etree` were used to parse external, untrusted UFDR XML files without proper protection against XML External Entity (XXE) attacks.
**Learning:** `xml.etree.ElementTree` is inherently vulnerable to XXE. Using it on user-supplied or unknown XML data can lead to data exfiltration or denial of service. `lxml.etree.iterparse` is also vulnerable unless `no_network=True` is provided.
**Prevention:** Always use `defusedxml` to parse untrusted XML instead of `xml.etree.ElementTree`. When using `lxml.etree.iterparse`, ensure `no_network=True` is passed as an argument.
