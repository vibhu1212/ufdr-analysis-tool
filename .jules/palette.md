## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2024-05-30 - Standardizing Streamlit Interactive Elements
**Learning:** In Streamlit, inline interactive elements (like side-by-side buttons in `st.columns`) often misalign and lack context for screen readers. Using `help="..."` provides a native browser tooltip acting as an accessible description, while `use_container_width=True` ensures uniform element widths across column layouts, improving visual rhythm.
**Action:** Always include `help` for icon-only or generic buttons (e.g., 'Export', 'Upload') and apply `use_container_width=True` when rendering interactive elements inside column grids to maintain a cohesive UI layout.
