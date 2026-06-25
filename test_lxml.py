import lxml.etree as ET
from io import BytesIO

xml = b"<root><child>text</child></root>"
try:
    for event, elem in ET.iterparse(BytesIO(xml), events=('end',), tag='*', resolve_entities=False, no_network=True):
        print(elem.tag)
except Exception as e:
    print(f"Error: {e}")
