## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-04-07 - Streamlit Early Return Anti-Pattern
**Learning:** Using early return statements for form validation in Streamlit causes subsequent UI components, like primary action buttons, to completely disappear, leading to poor UX.
**Action:** Explicitly evaluate validity without returning early, unconditionally render action buttons, and use `disabled=not is_valid` with a dynamic `help` tooltip to explain required actions.
