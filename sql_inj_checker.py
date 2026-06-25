import re
import os

with open('frontend/components/ufdr_upload_component.py', 'r') as f:
    content = f.read()

matches = re.finditer(r'execute\(f"PRAGMA table_info\(\{([^}]+)\}\)"\)', content)
for m in matches:
    print("Found PRAGMA:", m.group(0))

matches = re.finditer(r'execute\(f"SELECT \* FROM \{([^}]+)\}"\)', content)
for m in matches:
    print("Found SELECT:", m.group(0))

with open('rag/report_generator.py', 'r') as f:
    content = f.read()

matches = re.finditer(r'execute\(f"SELECT COUNT\(\*\) FROM \{([^}]+)\} WHERE case_id = \?", \(case_id,\)\)', content)
for m in matches:
    print("Found RAG SELECT:", m.group(0))
