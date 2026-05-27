## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.

## 2026-05-27 - Chat Interface Empty State
**Learning:** Users face a 'blank canvas' problem when encountering new AI chat interfaces with no history. Implementing a helpful empty state using native components (like `st.info` and `st.markdown`) guides users by providing example queries and explaining the feature's capabilities without breaking theming.
**Action:** Always provide an empty state with contextual examples for AI chat interfaces when `st.session_state.messages` is empty to improve user onboarding and interaction confidence.
