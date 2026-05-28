## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-24 - Streamlit Native Components for Empty States
**Learning:** Users face a 'blank canvas' problem when encountering new AI chat interfaces with no history. Furthermore, using `st.markdown(..., unsafe_allow_html=True)` to create custom empty states with hardcoded colors can cause severe contrast accessibility violations across light/dark themes.
**Action:** When a component lacks data (e.g., an empty chat history), implement a helpful empty state with example queries or guidance. Always prefer native Streamlit components (e.g., `st.info`, `st.container`, or native markdown) rather than custom HTML to ensure proper theming and accessibility.
