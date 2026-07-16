import sys

filepath = 'frontend/app.py'
with open(filepath, 'r', newline='') as f:
    content = f.read()

search_str = """            if st.button("📊 Generate Analysis", type="primary", key="cent_gen_btn", use_container_width=True):"""
search_str = search_str.replace('\n', '\r\n')
if search_str in content:
    print("Found")
else:
    print("Not found")
