## 2024-05-24 - [Avoid `eval()` on external metadata]
**Vulnerability:** Found `eval()` being used in `media/video_processor.py` to parse video frame rates from FFmpeg probe output (`video_stream.get('r_frame_rate', '0/1')`). This is a critical Remote Code Execution (RCE) vulnerability because an attacker could craft a malicious video file with embedded Python code in its metadata, which would be executed when the system runs `ffmpeg.probe()`.
**Learning:** External data from tools like FFmpeg should be treated as untrusted input. The assumption that video metadata will always be safely formatted as `"num/den"` is insecure.
**Prevention:** Never use `eval()` to parse strings. Use safe parsing methods such as string splitting (`str.split()`), regex, and explicit type conversion (`float()`, `int()`).

## 2024-05-30 - Fix XXE in streaming XML parser
**Vulnerability:** The application used `lxml.etree.iterparse` without explicitly disabling entity resolution, creating an XML External Entity (XXE) vulnerability when parsing untrusted UFDR XML reports.
**Learning:** Using `lxml.etree.iterparse` requires passing `resolve_entities=False` and `no_network=True` directly to the `iterparse` function call, as global parser configurations (like `ET.set_default_parser()`) do not consistently apply to `iterparse` depending on the lxml version.
**Prevention:** Always explicitly pass secure configuration flags (`resolve_entities=False, no_network=True`) to `lxml.etree.iterparse` when handling untrusted or external XML files.
