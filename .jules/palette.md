## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-02-24 - Streamlit Grid Buttons
**Learning:** When placing multiple buttons in `st.columns`, omitting `use_container_width=True` breaks visual alignment and leaves jagged layouts. Furthermore, primary action buttons (like exports) without `help` parameters lack screen-reader accessible descriptions of the specific export format or payload.
**Action:** Always pair `st.columns` buttons with `use_container_width=True` for uniform grid UI, and explicitly define `help` for icon-only or generic-text buttons to guarantee semantic clarity and accessibility.
