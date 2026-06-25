import lxml.etree as ET
from io import BytesIO

# Let's create a dummy file to read
with open("secret.txt", "w") as f:
    f.write("SECRET_CONTENTS_HERE")

malicious_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE foo [
   <!ELEMENT foo ANY >
   <!ENTITY xxe SYSTEM "secret.txt" >]>
<foo>&xxe;</foo>
"""

print("Testing iterparse default")
try:
    for event, elem in ET.iterparse(BytesIO(malicious_xml), events=('end',), tag='*'):
        if elem.text and "SECRET" in elem.text:
            print("XXE VULNERABILITY FOUND: Leaked content ->", elem.text)
            break
except Exception as e:
    print("Error:", e)

print("\nTesting standard parse default")
try:
    tree = ET.parse(BytesIO(malicious_xml))
    root = tree.getroot()
    if root.text and "SECRET" in root.text:
        print("XXE VULNERABILITY FOUND: Leaked content ->", root.text)
except Exception as e:
    print("Error:", e)
