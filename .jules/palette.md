## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-02-23 - Prevent Disappearing Action Buttons in Streamlit Forms
**Learning:** Using early `return` for form validation causes components below it (like primary action buttons) to vanish entirely, creating a jarring UX where users don't know where the submit button went.
**Action:** Explicitly evaluate validity without returning, render the button unconditionally with `disabled=not is_valid`, and use a dynamic `help` tooltip to explain the required fields.
