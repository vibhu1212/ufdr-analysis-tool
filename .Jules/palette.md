## 2024-04-05 - Streamlit Button Alignment & Tooltips
**Learning:** Using invalid kwargs like `width="stretch"` in Streamlit `st.button` fails silently, leaving buttons unaligned and poorly structured. In addition, providing tooltips (`help` parameter) is crucial for primary action buttons to improve user confidence and accessibility.
**Action:** Always use `use_container_width=True` for column-filling buttons and include `help` descriptions for UI accessibility and user guidance.
## 2024-03-24 - Initial Learnings\n**Learning:** This repo is a Streamlit application primarily, with some minimal React code in `frontend/src/`. It doesn't use `package.json` or standard node package managers at the root level.\n**Action:** Focus on Streamlit UI elements in Python, or the specific React file if applicable, but note that standard `pnpm` commands might not apply if it's not a standard node project.
## 2024-05-18 - Playwright Locators for Streamlit Sidebar
**Learning:** Streamlit sidebar navigation links (radio buttons rendered as labels) are extremely difficult to target reliably with Playwright using `locator('label').filter(has_text='<emoji> <Text>')`, frequently resulting in timeouts.
**Action:** Use simple text-based locators like `page.locator("text=Unified Search")` to bypass complex DOM structures and emoji matching issues when verifying Streamlit routing.
