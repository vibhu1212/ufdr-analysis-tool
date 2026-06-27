import lxml.etree as ET
try:
    for event, elem in ET.iterparse("nonexistent.xml", events=('end',), tag='*', resolve_entities=False, no_network=True):
        pass
except TypeError as e:
    print(f"TypeError: {e}")
except Exception as e:
    print(f"Other Error: {e}")
