for file in ["ingest/text_extractors.py", "parser/ufdr_ingestor.py", "parser/advanced_ufdr_parser.py"]:
    with open(file, 'r') as f:
        content = f.read()
    content = content.replace('''import xml.etree.ElementTree as ET''', '''import defusedxml.ElementTree as ET''')
    with open(file, 'w') as f:
        f.write(content)
