with open('frontend/app.py', 'r') as f:
    content = f.read()

# I am looking for the "Streamlit Anti-Pattern" described in the memory.
# "Avoid nesting st.download_button inside an st.button click block, as the button vanishes on script rerun. When managing download visibility via st.session_state, ensure the state key uniquely includes all relevant parameters (e.g., top_n, selected_case) so users can regenerate if parameters change. Additionally, check if the cached file path still exists on disk before rendering the download button; if not, clear the state."
