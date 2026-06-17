## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-20 - Standardize Action Buttons with Tooltips
**Learning:** Using `st.button` without the `help` argument leaves users without critical context on hover, reducing accessibility and guidance. Moreover, missing `use_container_width=True` on buttons placed inside columns breaks grid alignment and visual consistency.
**Action:** Consistently apply `use_container_width=True` for buttons inside layout columns and include descriptive `help="..."` tooltips for all primary and secondary action buttons to enhance UX and accessibility.
