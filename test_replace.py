import sys

with open("frontend/components/ufdr_upload_component.py", "r") as f:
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
        button_help = "Start processing the uploaded file" if is_valid else "Fill required fields (Case Name, Examiner Name) first"
        if st.button("🚀 Upload and Process", type="primary", use_container_width=True, disabled=not is_valid, help=button_help):"""

if search in content:
    print("Search text found")
else:
    print("Search text not found")
