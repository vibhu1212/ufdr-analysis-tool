import xml.etree.ElementTree as ET
from io import BytesIO

# Payload designed to read /etc/passwd via XXE
malicious_xml = b"""<?xml version="1.0" encoding="ISO-8859-1"?>
<!DOCTYPE foo [
   <!ELEMENT foo ANY >
   <!ENTITY xxe SYSTEM "file:///etc/passwd" >]>
<foo>&xxe;</foo>
"""

# Simulate how it's used in ingest/text_extractors.py, parser/ufdr_ingestor.py, parser/advanced_ufdr_parser.py
print("Testing standard ET.parse")
try:
    tree = ET.parse(BytesIO(malicious_xml))
    root = tree.getroot()
    if root.text and "root:x" in root.text:
        print("XXE VULNERABILITY FOUND: /etc/passwd content leaked!")
        print(root.text[:100] + "...")
    else:
         print("ElementTree seems to block external entities by default or doesn't resolve them:", root.text)
except Exception as e:
    print("Error:", type(e), e)
