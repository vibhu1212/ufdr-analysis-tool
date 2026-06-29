import sys

filepath = 'frontend/components/ufdr_upload_component.py'
with open(filepath, 'r', encoding='utf-8') as f:
    content = f.read()

search = """        # Validation
        if not case_name or not examiner_name:
            st.warning("⚠️ Please provide at least a Case Name and Examiner Name before uploading")
            return

        # Process button
        if st.button("🚀 Upload and Process", type="primary", use_container_width=True):"""

replace = """        # Validation
        is_valid = bool(case_name and examiner_name)
        if not is_valid:
            st.warning("⚠️ Please provide at least a Case Name and Examiner Name before uploading")

        btn_help = "Upload and process the case" if is_valid else "Fill in required fields (Case Name, Examiner Name) to upload"

        # Process button
        if st.button("🚀 Upload and Process", type="primary", use_container_width=True, disabled=not is_valid, help=btn_help):"""

if search in content:
    content = content.replace(search, replace)
    with open(filepath, 'w', encoding='utf-8') as f:
        f.write(content)
    print("Patched ufdr_upload_component.py successfully")
else:
    print("Could not find the target string in ufdr_upload_component.py")
    sys.exit(1)
