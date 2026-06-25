import lxml.etree as ET
from io import BytesIO

# Payload designed to read /etc/passwd via XXE
malicious_xml = b"""<?xml version="1.0" encoding="ISO-8859-1"?>
<!DOCTYPE foo [
   <!ELEMENT foo ANY >
   <!ENTITY xxe SYSTEM "file:///etc/passwd" >]>
<foo>&xxe;</foo>
"""

print("Testing iterparse with resolve_entities=False")
try:
    for event, elem in ET.iterparse(BytesIO(malicious_xml), events=('end',), tag='*', resolve_entities=False, no_network=True):
        if elem.text and "root:x" in elem.text:
            print("XXE VULNERABILITY FOUND")
        else:
            print("Safe! Entity not resolved.")
except Exception as e:
    print("Error:", e)
