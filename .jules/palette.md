## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-24 - Accessibility and Alignment in Streamlit Layouts
**Learning:** In Streamlit applications, columns created with `st.columns()` don't automatically stretch child components. This leaves buttons poorly aligned when displayed inline. Additionally, icon-only or terse buttons require explicit `help` parameters to act as ARIA labels/tooltips for screen readers.
**Action:** Always add `use_container_width=True` to interactive elements within columns to enforce grid alignment, and always provide a descriptive `help` tooltip for primary actions.
