import defusedxml.ElementTree as ET
from io import BytesIO

# Payload designed to read /etc/passwd via XXE
malicious_xml = b"""<?xml version="1.0" encoding="ISO-8859-1"?>
<!DOCTYPE foo [
   <!ELEMENT foo ANY >
   <!ENTITY xxe SYSTEM "file:///etc/passwd" >]>
<foo>&xxe;</foo>
"""

try:
    tree = ET.parse(BytesIO(malicious_xml))
    print("Parsed successfully!")
except Exception as e:
    print("Blocked by defusedxml:", type(e))
