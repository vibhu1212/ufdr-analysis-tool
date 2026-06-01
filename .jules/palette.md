## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-06-01 - Empty States for Blank Canvas Interfaces
**Learning:** Users face a "blank canvas" problem when encountering new AI chat interfaces with no history. Additionally, custom HTML with hardcoded hex colors for empty states can cause color contrast issues across themes.
**Action:** Always provide an empty state with example queries to guide users. Prefer native components (like `st.info` or `st.markdown` without unsafe HTML) to ensure proper theming and a11y color contrast out of the box.
