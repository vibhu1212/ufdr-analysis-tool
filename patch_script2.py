import sys

filepath = 'frontend/app.py'
with open(filepath, 'r') as f:
    content = f.read()

# Let's apply fixing the download button anti-pattern in the centrality tab
