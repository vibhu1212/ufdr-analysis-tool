with open('frontend/app.py', 'r', encoding='utf-8') as f:
    content = f.read()
if '@st.cache_data(ttl=2)\ndef get_case_list():' not in content:
    content = content.replace('def get_case_list():', '@st.cache_data(ttl=2)\ndef get_case_list():')
    content = content.replace('def get_case_statistics(case_id):', '@st.cache_data(ttl=2)\ndef get_case_statistics(case_id):')
    with open('frontend/app.py', 'w', encoding='utf-8') as f:
        f.write(content)
    print("Patched cache successfully.")
else:
    print("Cache already patched.")
