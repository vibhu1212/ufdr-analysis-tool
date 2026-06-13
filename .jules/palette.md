## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-06-13 - Streamlit Button Layout & Accessibility
**Learning:** Streamlit buttons in columns must use `use_container_width=True` to maintain consistent widths and avoid silent alignment breaks. Furthermore, buttons lacking text descriptions or primarily using icons benefit significantly from the `help` parameter, which provides native tooltips for accessibility.
**Action:** Always apply `use_container_width=True` to buttons within column layouts and include descriptive `help` kwargs for accessibility.
