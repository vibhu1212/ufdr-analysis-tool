import os
files_with_xml = [
    "data/generate_samples.py",
    "ingest/text_extractors.py",
    "parser/ufdr_parser.py",
    "parser/advanced_ufdr_parser.py",
    "parser/ufdr_ingestor.py"
]
for f in files_with_xml:
    print(f"\n--- {f} ---")
    os.system(f"grep -n 'ET.parse' {f} || true")
    os.system(f"grep -n 'ET.fromstring' {f} || true")
    os.system(f"grep -n 'ET.iterparse' {f} || true")
