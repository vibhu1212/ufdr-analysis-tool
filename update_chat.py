import textwrap

diff = """<<<<<<< SEARCH
    # Display existing chat history
    for message in st.session_state.messages:
        display_chat_message(
            message["role"],
            message["content"],
            message.get("citations"),
            message.get("query_type", ""),
        )
=======
    # Display existing chat history
    if not st.session_state.messages:
        st.markdown(
            textwrap.dedent('''
            <div style="display: flex; flex-direction: column; align-items: center; justify-content: center; padding: 4rem 1rem; text-align: center; color: var(--text-secondary);">
                <div style="font-size: 3rem; margin-bottom: 1rem;">💬</div>
                <h3 style="color: var(--text-primary); margin-bottom: 0.5rem; font-weight: 600;">Start Your Investigation</h3>
                <p style="max-width: 500px; margin-bottom: 2rem; line-height: 1.5;">
                    Ask questions about the extracted forensic data. The AI will search across messages, contacts, calls, and locations to find relevant evidence.
                </p>
                <div style="display: flex; gap: 1rem; flex-wrap: wrap; justify-content: center; max-width: 600px;">
                    <div class="analysis-card" style="padding: 0.75rem 1rem; font-size: 0.9rem;">
                        "Show me all messages with John Doe"
                    </div>
                    <div class="analysis-card" style="padding: 0.75rem 1rem; font-size: 0.9rem;">
                        "Where was the device on October 5th?"
                    </div>
                    <div class="analysis-card" style="padding: 0.75rem 1rem; font-size: 0.9rem;">
                        "Find references to the meeting"
                    </div>
                </div>
            </div>
            '''),
            unsafe_allow_html=True
        )
    else:
        for message in st.session_state.messages:
            display_chat_message(
                message["role"],
                message["content"],
                message.get("citations"),
                message.get("query_type", ""),
            )
>>>>>>> REPLACE"""

with open("frontend/components/chat_interface.py", "r") as f:
    content = f.read()

# Make sure we import textwrap
if "import textwrap" not in content:
    content = content.replace("import sys\n", "import sys\nimport textwrap\n")

# Apply diff (simple replacement)
content = content.replace(
"""    # Display existing chat history
    for message in st.session_state.messages:
        display_chat_message(
            message["role"],
            message["content"],
            message.get("citations"),
            message.get("query_type", ""),
        )""",
"""    # Display existing chat history
    if not st.session_state.messages:
        st.markdown(
            textwrap.dedent('''
            <div style="display: flex; flex-direction: column; align-items: center; justify-content: center; padding: 4rem 1rem; text-align: center; color: var(--text-secondary);">
                <div style="font-size: 3rem; margin-bottom: 1rem;">💬</div>
                <h3 style="color: var(--text-primary); margin-bottom: 0.5rem; font-weight: 600;">Start Your Investigation</h3>
                <p style="max-width: 500px; margin-bottom: 2rem; line-height: 1.5;">
                    Ask questions about the extracted forensic data. The AI will search across messages, contacts, calls, and locations to find relevant evidence.
                </p>
                <div style="display: flex; gap: 1rem; flex-wrap: wrap; justify-content: center; max-width: 600px;">
                    <div class="analysis-card" style="padding: 0.75rem 1rem; font-size: 0.9rem;">
                        "Show me all messages with John Doe"
                    </div>
                    <div class="analysis-card" style="padding: 0.75rem 1rem; font-size: 0.9rem;">
                        "Where was the device on October 5th?"
                    </div>
                    <div class="analysis-card" style="padding: 0.75rem 1rem; font-size: 0.9rem;">
                        "Find references to the meeting"
                    </div>
                </div>
            </div>
            '''),
            unsafe_allow_html=True
        )
    else:
        for message in st.session_state.messages:
            display_chat_message(
                message["role"],
                message["content"],
                message.get("citations"),
                message.get("query_type", ""),
            )""")

with open("frontend/components/chat_interface.py", "w") as f:
    f.write(content)
