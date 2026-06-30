import re

with open('frontend/app.py', 'r') as f:
    content = f.read()

funcs = ['get_case_list', 'get_case_statistics']
for func in funcs:
    pattern = r'(@st\.cache_data.*?)\n(?:def ' + func + ')'
    match = re.search(pattern, content, re.DOTALL | re.MULTILINE)
    if match:
        print(f"Found cache for {func}:\n{match.group(1)}")
    else:
        print(f"No cache found for {func}")
