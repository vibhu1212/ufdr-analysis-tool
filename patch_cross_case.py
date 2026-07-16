import sys

filepath = 'frontend/app.py'
with open(filepath, 'rb') as f:
    content = f.read()

search_block = b'''        # Multi-select for cross-case analysis\r
        cross_case_selection = st.multiselect(\r
            "Select 2 or more cases to analyze connections",\r
            options=all_cases,\r
            default=[],\r
            help="Select multiple cases to find shared entities and connections",\r
            key="cross_case_select"\r
        )\r
        \r
        if len(cross_case_selection) < 2:\r
            st.info("\xf0\x9f\x91\x89 Please select at least 2 cases to find connections")\r
        else:\r
            st.success(f"\xe2\x9c\x85 Selected {len(cross_case_selection)} cases for analysis")\r
            \r
            # Show selected cases\r
            with st.expander("\xf0\x9f\x93\x8a View Selected Cases", expanded=False):\r
                for i, case_id in enumerate(cross_case_selection, 1):\r
                    stats = get_case_statistics(case_id)\r
                    col1, col2, col3, col4 = st.columns(4)\r
                    with col1:\r
                        st.metric(f"Case {i}", case_id)\r
                    with col2:\r
                        st.metric("Messages", stats.get('messages', 0))\r
                    with col3:\r
                        st.metric("Calls", stats.get('calls', 0))\r
                    with col4:\r
                        st.metric("Contacts", stats.get('contacts', 0))\r
                    st.markdown("---")\r
            \r
            # Analysis settings\r
            st.markdown('</div>', unsafe_allow_html=True) # End Case Selection Panel\r
            \r
\r
            \r
            if st.button("\xf0\x9f\x94\x8d Analyze Connections", type="primary", use_container_width=True, key="cross_case_analyze_btn"):'''

replace_block = b'''        # Multi-select for cross-case analysis\r
        cross_case_selection = st.multiselect(\r
            "Select 2 or more cases to analyze connections",\r
            options=all_cases,\r
            default=[],\r
            help="Select multiple cases to find shared entities and connections",\r
            key="cross_case_select"\r
        )\r
        \r
        is_valid = len(cross_case_selection) >= 2\r
\r
        if not is_valid:\r
            st.info("\xf0\x9f\x91\x89 Please select at least 2 cases to find connections")\r
        else:\r
            st.success(f"\xe2\x9c\x85 Selected {len(cross_case_selection)} cases for analysis")\r
            \r
            # Show selected cases\r
            with st.expander("\xf0\x9f\x93\x8a View Selected Cases", expanded=False):\r
                for i, case_id in enumerate(cross_case_selection, 1):\r
                    stats = get_case_statistics(case_id)\r
                    col1, col2, col3, col4 = st.columns(4)\r
                    with col1:\r
                        st.metric(f"Case {i}", case_id)\r
                    with col2:\r
                        st.metric("Messages", stats.get('messages', 0))\r
                    with col3:\r
                        st.metric("Calls", stats.get('calls', 0))\r
                    with col4:\r
                        st.metric("Contacts", stats.get('contacts', 0))\r
                    st.markdown("---")\r
            \r
        # Analysis settings\r
        st.markdown('</div>', unsafe_allow_html=True) # End Case Selection Panel\r
        \r
        button_help = "Run cross-case analysis" if is_valid else "Select at least 2 cases to enable analysis"\r
        if st.button("\xf0\x9f\x94\x8d Analyze Connections", type="primary", use_container_width=True, key="cross_case_analyze_btn", disabled=not is_valid, help=button_help):'''

if search_block in content:
    print("Match found, applying patch!")
    new_content = content.replace(search_block, replace_block)
    with open(filepath, 'wb') as f:
        f.write(new_content)
else:
    print("Match NOT found!")
