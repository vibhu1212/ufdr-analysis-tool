import sys

filepath = 'frontend/components/chat_interface.py'
with open(filepath, 'r', newline='') as f:
    content = f.read()

import re
early_returns = re.findall(r'if not [a-zA-Z_]+:\n\s+st\.warning\([^)]+\)\n\s+return', content)
print("chat_interface early returns:", early_returns)
