import re

with open('frontend/app.py', 'r') as f:
    content = f.read()

# Let's search for "if st.button" and "st.download_button" in the same block.
# I already found some in the export section:

# 1710:                if st.button("📄 Export CSV", key="cent_export_csv"):
#                         ...
# 1722:                                st.download_button(
#                                           ...
