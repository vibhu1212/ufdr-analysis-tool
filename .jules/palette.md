## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-06-02 - Streamlit Empty States Theme Accessibility
**Learning:** Hardcoding custom HTML with explicit light/dark hex colors or highly transparent backgrounds for empty states in Streamlit (e.g., using `st.markdown(..., unsafe_allow_html=True)`) causes severe color contrast accessibility violations across different light/dark themes.
**Action:** When implementing empty states (like in a chat interface), always prefer native Streamlit components (`st.info`, `st.container`, native markdown) to ensure proper theming and color contrast accessibility across both light and dark modes natively.
