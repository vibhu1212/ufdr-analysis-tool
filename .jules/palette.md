## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-04-07 - Form Validation State Visibility
**Learning:** Using early return statements for form validation in Streamlit causes subsequent primary action buttons to disappear completely, creating a confusing user experience where the user doesn't know what action is blocked.
**Action:** Always render primary action buttons unconditionally and manage their interactability using the `disabled` parameter tied to the validation state, complemented by a dynamic `help` tooltip explaining the requirement.
