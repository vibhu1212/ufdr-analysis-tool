## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-15 - Streamlit Form Validation Anti-Pattern
**Learning:** Early exits or conditional rendering based on form validation in Streamlit causes primary action buttons to vanish completely from the UI, resulting in a confusing user experience.
**Action:** Explicitly evaluate form validity using an `is_valid` variable and render primary buttons unconditionally. Use `disabled=not is_valid` combined with a dynamic `help` tooltip to provide clear, accessible feedback on required actions.
