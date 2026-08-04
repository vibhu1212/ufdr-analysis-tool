## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-08-04 - Improve Button Hit Areas and Tooltips
**Learning:** Streamlit buttons often fail to fill column widths, resulting in small click areas. Applying `use_container_width=True` makes them stretch properly. Additionally, adding `help="..."` text significantly improves accessibility by providing native tooltips and screen reader context for buttons that lack explicit descriptive labels.
**Action:** Always add `use_container_width=True` and `help` text to important action buttons.
