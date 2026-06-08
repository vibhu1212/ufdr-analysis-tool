## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-05-24 - Streamlit Empty States in Chat Interfaces
**Learning:** Conversational interfaces without an initial context can leave users confused about what actions they can take. Empty states providing examples enhance discoverability.
**Action:** Always add an empty state to `st.chat_input` based interfaces using a simple `if not st.session_state.messages:` check to display a welcoming message and example queries.
