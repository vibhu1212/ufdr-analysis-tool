## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-18 - Prevent Blank Canvas in Chat UI
**Learning:** Users face a "blank canvas" problem when encountering new AI chat interfaces with no history.
**Action:** Implement an empty state with example queries using native Streamlit components (`st.info`, `st.markdown`) to guide users and improve onboarding when `st.session_state.messages` is empty.
