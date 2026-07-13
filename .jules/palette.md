## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-07-13 - Avoid Early Returns for Form Validation in Streamlit
**Learning:** Using early `return` statements for form validation in Streamlit causes subsequent components, like primary action buttons, to completely vanish from the UI instead of rendering in a disabled state.
**Action:** Explicitly evaluate validity (e.g., `is_valid = bool(...)`), render buttons unconditionally using `disabled=not is_valid`, and provide context with a dynamic `help` tooltip to explain the required actions.
