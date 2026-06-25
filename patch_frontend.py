import os

filepath = "frontend/app.py"
with open(filepath, "r") as f:
    content = f.read()

if "@st.cache_data(ttl=2)" not in content.split("def get_case_list()")[0][-50:]:
    content = content.replace("def get_case_list():", "@st.cache_data(ttl=2)\ndef get_case_list():")

if "@st.cache_data(ttl=2)" not in content.split("def get_case_statistics(case_id)")[0][-50:]:
    content = content.replace("def get_case_statistics(case_id):", "@st.cache_data(ttl=2)\ndef get_case_statistics(case_id):")

with open(filepath, "w") as f:
    f.write(content)

filepath = "frontend/components/ufdr_upload_component.py"
with open(filepath, "r") as f:
    content = f.read()

if "@st.cache_data(ttl=2)" not in content.split("def get_case_statistics(case_id)")[0][-50:]:
    content = content.replace("def get_case_statistics(case_id):", "@st.cache_data(ttl=2)\ndef get_case_statistics(case_id):")

with open(filepath, "w") as f:
    f.write(content)

print("Patched!")
