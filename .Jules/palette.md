## 2024-04-05 - Streamlit Button Alignment & Tooltips
**Learning:** Using invalid kwargs like `width="stretch"` in Streamlit `st.button` fails silently, leaving buttons unaligned and poorly structured. In addition, providing tooltips (`help` parameter) is crucial for primary action buttons to improve user confidence and accessibility.
**Action:** Always use `use_container_width=True` for column-filling buttons and include `help` descriptions for UI accessibility and user guidance.
## 2024-03-24 - Initial Learnings\n**Learning:** This repo is a Streamlit application primarily, with some minimal React code in `frontend/src/`. It doesn't use `package.json` or standard node package managers at the root level.\n**Action:** Focus on Streamlit UI elements in Python, or the specific React file if applicable, but note that standard `pnpm` commands might not apply if it's not a standard node project.

## $(date +%Y-%m-%d) - Added Empty State for Chat Interface
**Learning:** Adding empty states to components without data (e.g. an empty chat history) guides new users and provides actionable examples. Using Streamlit's `st.markdown(..., unsafe_allow_html=True)` with inline styles is an effective way to implement this while remaining within existing UI boundaries, avoiding a blank and confusing canvas.
**Action:** When working on Streamlit interfaces or similar UI frameworks, look for empty states (like empty lists or blank chats) and provide default 'Try asking...' or 'Quick Actions' to help users get started.
