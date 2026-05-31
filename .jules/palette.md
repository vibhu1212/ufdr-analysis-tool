## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-05-31 - Empty State for Chat Interface
**Learning:** Users face a "blank canvas" problem when encountering new AI chat interfaces without history. Providing an empty state with example queries effectively guides users and improves onboarding.
**Action:** Implement helpful empty states with example queries or guidance when a component lacks data (e.g., an empty chat history). Use native components like `st.info` and `st.container` to ensure proper theming and color contrast accessibility across light and dark modes instead of custom raw HTML injections.
