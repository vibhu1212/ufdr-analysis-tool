filepath = "frontend/components/ufdr_upload_component.py"
with open(filepath, "r", newline="") as f:
    content = f.read()
# find index of "# Validation"
idx = content.find("# Validation")
if idx != -1:
    print(repr(content[idx:idx+350]))
