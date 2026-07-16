import re

with open('frontend/app.py', 'r') as f:
    content = f.read()

# I am looking for empty state with helpful call-to-action
# Let's search for "if not cases"
empty_states = re.findall(r'if not [a-zA-Z_]+:\n\s+st\.warning\([^)]+\)\n\s+return', content)
for state in empty_states:
    print(state)
