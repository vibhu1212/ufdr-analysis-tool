## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-18 - Streamlit Early Return Button Anti-Pattern
**Learning:** Using early `return` statements for form validation in Streamlit causes primary action buttons placed below the validation logic to completely disappear from the UI, confusing users.
**Action:** Always render primary buttons regardless of form validity. Evaluate validity explicitly (`is_valid`) and use Streamlit's `disabled` prop alongside dynamic `help` tooltips to clearly explain what inputs are missing.
