## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-06-10 - Streamlit Export Button UX Improvements
**Learning:** Export buttons placed in Streamlit columns without `use_container_width=True` cause misaligned and squished layouts on different screen sizes. Additionally, brief text buttons lack context for screen readers and users without tooltips.
**Action:** Always include `use_container_width=True` for buttons placed inside layout columns to ensure consistent stretching, and always provide a `help` parameter for critical action buttons to improve accessibility and user confidence.
