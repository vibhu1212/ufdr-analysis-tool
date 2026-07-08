import sys

def patch():
    with open('frontend/app.py', 'r', newline='') as f:
        content = f.read()

    search_lines = [
        "        if len(cross_case_selection) < 2:",
        "            st.info(\"👉 Please select at least 2 cases to find connections\")",
        "        else:",
        "            st.success(f\"✅ Selected {len(cross_case_selection)} cases for analysis\")",
        "            ",
        "            # Show selected cases",
        "            with st.expander(\"📊 View Selected Cases\", expanded=False):",
        "                for i, case_id in enumerate(cross_case_selection, 1):",
        "                    stats = get_case_statistics(case_id)",
        "                    col1, col2, col3, col4 = st.columns(4)",
        "                    with col1:",
        "                        st.metric(f\"Case {i}\", case_id)",
        "                    with col2:",
        "                        st.metric(\"Messages\", stats.get('messages', 0))",
        "                    with col3:",
        "                        st.metric(\"Calls\", stats.get('calls', 0))",
        "                    with col4:",
        "                        st.metric(\"Contacts\", stats.get('contacts', 0))",
        "                    st.markdown(\"---\")",
        "            ",
        "            # Analysis settings",
        "            st.markdown('</div>', unsafe_allow_html=True) # End Case Selection Panel",
        "            ",
        "",
        "            ",
        "            if st.button(\"🔍 Analyze Connections\", type=\"primary\", use_container_width=True, key=\"cross_case_analyze_btn\"):"
    ]

    replace_lines = [
        "        is_valid = len(cross_case_selection) >= 2",
        "        ",
        "        if not is_valid:",
        "            st.info(\"👉 Please select at least 2 cases to find connections\")",
        "        else:",
        "            st.success(f\"✅ Selected {len(cross_case_selection)} cases for analysis\")",
        "            ",
        "            # Show selected cases",
        "            with st.expander(\"📊 View Selected Cases\", expanded=False):",
        "                for i, case_id in enumerate(cross_case_selection, 1):",
        "                    stats = get_case_statistics(case_id)",
        "                    col1, col2, col3, col4 = st.columns(4)",
        "                    with col1:",
        "                        st.metric(f\"Case {i}\", case_id)",
        "                    with col2:",
        "                        st.metric(\"Messages\", stats.get('messages', 0))",
        "                    with col3:",
        "                        st.metric(\"Calls\", stats.get('calls', 0))",
        "                    with col4:",
        "                        st.metric(\"Contacts\", stats.get('contacts', 0))",
        "                    st.markdown(\"---\")",
        "            ",
        "        # Analysis settings",
        "        st.markdown('</div>', unsafe_allow_html=True) # End Case Selection Panel",
        "        ",
        "        btn_help = \"Start cross-case analysis\" if is_valid else \"Select at least 2 cases to enable analysis\"",
        "        if st.button(\"🔍 Analyze Connections\", type=\"primary\", use_container_width=True, key=\"cross_case_analyze_btn\", disabled=not is_valid, help=btn_help):"
    ]

    search_str = '\r\n'.join(search_lines)
    replace_str = '\r\n'.join(replace_lines)

    if search_str in content:
        content = content.replace(search_str, replace_str)
        with open('frontend/app.py', 'w', newline='') as f:
            f.write(content)
        print("Success")
    else:
        print("Search string not found")
        # Let's see what is actually there for debugging
        idx = content.find("if len(cross_case_selection) < 2:")
        if idx != -1:
            print(repr(content[idx:idx+100]))

patch()
