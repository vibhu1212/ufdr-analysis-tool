## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.

## 2024-07-02 - Streamlit Early Return Anti-Pattern
**Learning:** Using an early `return` statement in Streamlit for form validation causes all components below it, including primary action buttons, to completely disappear from the UI. This leads to confusing UX as users don't know where the submit button is.
**Action:** Explicitly evaluate validity (e.g., `is_valid = bool(...)`), render buttons unconditionally, and use `disabled=not is_valid` alongside a dynamic `help` tooltip to guide the user.
