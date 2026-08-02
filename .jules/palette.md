## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-24 - Accessible Tooltips for Export Buttons
**Learning:** Streamlit components like `st.button` fail silently when applying traditional CSS width settings like `width="stretch"`. Using `use_container_width=True` is required for proper column expansion. Furthermore, adding `help` text serves a dual purpose: improving mouse-hover UX and providing accessible descriptions for screen readers.
**Action:** Always use `use_container_width=True` for layout-critical buttons inside columns and leverage the `help` parameter to add accessible context to all interactive elements.
