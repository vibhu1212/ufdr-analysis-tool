## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-24 - Fixed Streamlit Download Button Anti-Pattern
**Learning:** Nesting `st.download_button` inside an `st.button` click block is a major UX anti-pattern in Streamlit. It causes the interface to silently fail when the user clicks download because the component vanishes on script rerun.
**Action:** When creating multi-step export flows in Streamlit, always use `st.session_state` to store the generation status, and conditionally render the `st.download_button` at the top level of the UI block so it persists across reruns.
