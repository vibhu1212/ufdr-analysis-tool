## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-04-07 - Streamlit Early Return Anti-Pattern
**Learning:** Early returns used for validation in Streamlit hide all subsequent components, confusing users when primary action buttons completely disappear instead of being disabled.
**Action:** Explicitly evaluate validity without returning early, conditionally render warning messages, and pass the boolean valid state to subsequent action buttons to disable them while providing a helpful tooltip explaining what's missing.
