content = ""
with open('frontend/components/ufdr_upload_component.py', 'r') as f:
    content = f.read()

# Streamlit Anti-Pattern: Using early `return` statements for form validation causes components below it, such as primary action buttons, to completely disappear from the UI. Instead, explicitly evaluate validity (e.g., `is_valid = bool(...)`), render the buttons unconditionally, and use `disabled=not is_valid` alongside a dynamic `help` tooltip to explain the required actions.

new_content = content.replace("""        # Validation
        if not case_name or not examiner_name:
            st.warning("⚠️ Please provide at least a Case Name and Examiner Name before uploading")
            return

        # Process button
        if st.button("🚀 Upload and Process", type="primary", use_container_width=True):""",
"""        # Validation
        is_valid = bool(case_name and examiner_name)
        if not is_valid:
            st.warning("⚠️ Please provide at least a Case Name and Examiner Name before uploading")

        button_help = "Fill required fields to upload" if not is_valid else "Upload and process UFDR file"

        # Process button
        if st.button("🚀 Upload and Process", type="primary", use_container_width=True, disabled=not is_valid, help=button_help):""")

with open('frontend/components/ufdr_upload_component.py', 'w') as f:
    f.write(new_content)
