## 2025-04-07 - Streamlit Button Invalid Width Argument
**Learning:** In Streamlit, applying `width="stretch"` to native components like `st.button` or `st.dataframe` does not throw an error but is an invalid argument. It fails silently.
**Action:** Always use `use_container_width=True` to expand components to the column or container width in Streamlit, avoiding `width="stretch"`. Additionally, when making basic interaction components like `st.button`, use the `help` argument to easily provide context as a tooltip on hover.
## 2025-02-24 - Provide Contextual Disabled States
**Learning:** When users must complete a form before proceeding, hiding the primary action button entirely breaks their mental model of the sequence and can make the UI feel unpredictable.
**Action:** Always render the primary action button but set it to disabled with a helpful tooltip explaining what fields are missing, rather than removing it from the UI.
