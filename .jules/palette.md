## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-10-24 - Prevent Form Button Jumping
**Learning:** Using early `return` statements for form validation in Streamlit causes primary action buttons to disappear, confusing users and creating a jarring layout shift.
**Action:** Unconditionally render action buttons and use the `disabled` parameter tied to validation state, paired with a dynamic `help` tooltip to explain the required actions for better accessibility and flow.
