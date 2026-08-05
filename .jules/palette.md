## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-06-15 - Added Empty State for Chat and Selectbox Placeholders
**Learning:** Initializing selectboxes with a placeholder rather than defaulting to the first option prevents unintended navigation and provides a cleaner starting point. Additionally, providing an empty state in a chat interface with suggested prompts drastically reduces user friction and clarifies the component's purpose.
**Action:** Always include empty states for lists/chats and use explicit placeholders (`index=None, placeholder="..."`) for selectboxes when no default selection is logically required.
