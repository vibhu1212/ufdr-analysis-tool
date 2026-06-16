## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-06-16 - Consistent Button Sizing and Tooltips in Streamlit Columns
**Learning:** Streamlit buttons inside `st.columns()` don't automatically stretch to fill the column width, leading to jagged layouts. Additionally, icon+text buttons without tooltips lack proper context for screen readers.
**Action:** Always use `use_container_width=True` for buttons inside columns to maintain a uniform grid layout, and include the `help` parameter to provide accessible tooltips describing the action.
