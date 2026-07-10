## 2024-04-05 - Streamlit Button Alignment & Tooltips
**Learning:** Using invalid kwargs like `width="stretch"` in Streamlit `st.button` fails silently, leaving buttons unaligned and poorly structured. In addition, providing tooltips (`help` parameter) is crucial for primary action buttons to improve user confidence and accessibility.
**Action:** Always use `use_container_width=True` for column-filling buttons and include `help` descriptions for UI accessibility and user guidance.
## 2024-03-24 - Initial Learnings\n**Learning:** This repo is a Streamlit application primarily, with some minimal React code in `frontend/src/`. It doesn't use `package.json` or standard node package managers at the root level.\n**Action:** Focus on Streamlit UI elements in Python, or the specific React file if applicable, but note that standard `pnpm` commands might not apply if it's not a standard node project.

## 2025-02-27 - Streamlit Early Return Form Validation
**Learning:** Using early `return` statements for form validation in Streamlit causes components below it, such as primary action buttons, to completely disappear from the UI. This is a confusing UX as the user doesn't see what the form will do or what fields they need to fill to proceed.
**Action:** Always evaluate validity (e.g., `is_valid = bool(...)`), render the buttons unconditionally, and use `disabled=not is_valid` alongside a dynamic `help` tooltip to explain the required actions.
