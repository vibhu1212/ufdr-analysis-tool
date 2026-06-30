with open('frontend/app.py', 'r') as f:
    content = f.read()

import re

# We will apply @st.cache_data(ttl=300) to get_case_list and get_case_statistics

if '@st.cache_data' not in content:
    content = content.replace('def get_case_list():', '@st.cache_data(ttl=2)\ndef get_case_list():')
    content = content.replace('def get_case_statistics(case_id):', '@st.cache_data(ttl=2)\ndef get_case_statistics(case_id):')

    with open('frontend/app.py', 'w') as f:
        f.write(content)
    print("Patched cache")
else:
    print("Cache already patched")
