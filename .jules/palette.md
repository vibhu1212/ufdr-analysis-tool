## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-05-26 - Streamlit Empty States in Chat Interfaces
**Learning:** Users face a "blank canvas" problem when encountering new AI chat interfaces with no history. Providing an empty state with example queries significantly guides users and improves onboarding. In Streamlit, native components like `st.info` and `st.columns` should be used instead of custom raw HTML to ensure proper theming and color contrast accessibility across light/dark modes.
**Action:** Always implement a helpful empty state with example queries when building chat interfaces or similar components that lack initial data, utilizing native Streamlit layout components.
