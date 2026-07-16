import sys

filepath = 'frontend/app.py'
with open(filepath, 'r', newline='') as f:
    content = f.read()

search_block = """            with col4:
                if st.button("📁 Full Report", key="cent_full_report"):
                    with st.spinner("Generating full investigation report..."):
                        try:
                            from visualization.graph_export import GraphExporter
                            exporter = GraphExporter()
                            report_paths = exporter.create_investigation_report(case_id=selected_case)
                            if report_paths:
                                st.success(f"✅ Generated {len(report_paths)} files!")
                                st.info("Check the exports/ directory for all generated files")
                        except Exception as e:
                            st.error(f"Report generation failed: {e}")"""
search_block = search_block.replace('\n', '\r\n')
if search_block in content:
    print("Match found, skip")
else:
    print("Match NOT found!")
