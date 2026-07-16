import re
with open('frontend/app.py', 'r') as f:
    content = f.read()

empty_states = re.findall(r'if not \w+:', content)
print(empty_states)
