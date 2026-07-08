## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-18 - Avoid Hidden Primary Action Buttons in Forms
**Learning:** Using an early `return` or nested `if/else` to hide a primary submit/action button when validation fails is an anti-pattern. Users may not realize what action they are supposed to take if the button doesn't exist.
**Action:** Evaluate form validity (e.g., `is_valid = bool(...)`), render the buttons unconditionally, and use `disabled=not is_valid` alongside a dynamic `help` tooltip to explain the required actions.
