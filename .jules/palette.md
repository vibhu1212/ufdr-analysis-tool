## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-04-07 - Streamlit Nested Download Button Anti-Pattern
**Learning:** Nesting an `st.download_button` inside an `st.button` click block is an anti-pattern. Because Streamlit reruns the script upon interaction, the outer button's state resets, requiring the user to click twice or causing the download to fail silently.
**Action:** Always render `st.download_button` directly at the top level or manage its visibility using `st.session_state` (e.g., storing the generated file path in session state when the first button is clicked, then conditionally rendering the download button). Also use `use_container_width=True` and `help` on buttons.
