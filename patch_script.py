import sys

filepath = 'frontend/components/ufdr_upload_component.py'
with open(filepath, 'r') as f:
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

        # Process button
        button_help = "Click to upload and process" if is_valid else "⚠️ Please provide at least a Case Name and Examiner Name before uploading"
        if st.button("🚀 Upload and Process", type="primary", use_container_width=True, disabled=not is_valid, help=button_help):"""

if search in content:
    content = content.replace(search, replace)
    with open(filepath, 'w') as f:
        f.write(content)
    print("Patch applied!")
else:
    print("Search block NOT found!")
