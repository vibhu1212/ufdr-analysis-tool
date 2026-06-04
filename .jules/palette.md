## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-18 - [Add empty state guidance to chat interface]
**Learning:** [Streamlit chat interfaces present a blank canvas when history is empty, which is confusing for new users and lacks accessible guidance. Native Streamlit components like `st.info` and `st.markdown` should be used instead of custom HTML to ensure proper accessibility and contrast across light/dark themes.]
**Action:** [Always implement an empty state for conversational UIs that lack data, providing example queries and helpful context using native Streamlit primitives to guide the user naturally.]
