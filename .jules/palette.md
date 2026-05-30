## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-30 - Helpful Empty States in Conversational Interfaces
**Learning:** Conversational AI interfaces without prior history present a "blank canvas" problem where users don't know what to ask or what the system's capabilities are.
**Action:** Always provide a rich empty state using `st.info` and `st.markdown` that includes a welcome message and a bulleted list of example queries or capabilities.
