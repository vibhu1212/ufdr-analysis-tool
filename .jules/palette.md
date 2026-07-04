## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-05-24 - Streamlit Early Return Anti-Pattern
**Learning:** Using an early `return` for form validation in Streamlit causes subsequent UI components, like primary action buttons, to completely disappear. This breaks the user's mental model of what actions are available and creates a jarring experience.
**Action:** Evaluate form validity explicitly and keep action buttons permanently visible in the UI. Use the `disabled` property alongside a dynamic `help` tooltip on the button to guide users on how to unblock the action.
