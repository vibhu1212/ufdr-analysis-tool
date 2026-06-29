## 2024-04-05 - Streamlit Button Alignment & Tooltips
**Learning:** Using invalid kwargs like `width="stretch"` in Streamlit `st.button` fails silently, leaving buttons unaligned and poorly structured. In addition, providing tooltips (`help` parameter) is crucial for primary action buttons to improve user confidence and accessibility.
**Action:** Always use `use_container_width=True` for column-filling buttons and include `help` descriptions for UI accessibility and user guidance.
## 2024-03-24 - Initial Learnings\n**Learning:** This repo is a Streamlit application primarily, with some minimal React code in `frontend/src/`. It doesn't use `package.json` or standard node package managers at the root level.\n**Action:** Focus on Streamlit UI elements in Python, or the specific React file if applicable, but note that standard `pnpm` commands might not apply if it's not a standard node project.

## 2024-06-29 - Prevent Vanishing UI Components in Streamlit
**Learning:** Using early `return` statements to enforce form validation in Streamlit causes primary action buttons further down the layout to completely disappear from the UI, frustrating users and breaking discoverability.
**Action:** Always render primary action buttons unconditionally. Evaluate form validity explicitly (e.g., `is_valid = bool(...)`) and use the component's `disabled` parameter along with a dynamic `help` tooltip to communicate validation requirements.
