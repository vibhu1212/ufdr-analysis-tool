with open("parser/ufdr_parser.py", 'r') as f:
    content = f.read()
content = content.replace(
    '''for event, elem in ET.iterparse(xml_file, events=('end',), tag='*'):''',
    '''for event, elem in ET.iterparse(xml_file, events=('end',), tag='*', resolve_entities=False, no_network=True):'''
)
with open("parser/ufdr_parser.py", 'w') as f:
    f.write(content)
