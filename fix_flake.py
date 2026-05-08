with open("frontend/components/chat_interface.py", "r") as f:
    content = f.read()

if "from itertools import islice" not in content:
    content = content.replace("import sys\n", "import sys\nfrom itertools import islice\n")

with open("frontend/components/chat_interface.py", "w") as f:
    f.write(content)
