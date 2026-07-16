import re

with open('frontend/app.py', 'r') as f:
    content = f.read()

st_buttons = re.findall(r'st\.download_button\([^)]+\)', content)
for btn in st_buttons:
    print(btn)
