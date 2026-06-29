## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-06-29 - Prevent Vanishing UI Components in Streamlit
**Learning:** Using early `return` statements to enforce form validation in Streamlit causes primary action buttons further down the layout to completely disappear from the UI, frustrating users and breaking discoverability.
**Action:** Always render primary action buttons unconditionally. Evaluate form validity explicitly (e.g., `is_valid = bool(...)`) and use the component's `disabled` parameter along with a dynamic `help` tooltip to communicate validation requirements.
