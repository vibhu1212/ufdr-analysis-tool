import sys

filepath = 'frontend/app.py'
with open(filepath, 'r') as f:
    content = f.read()

search = """                if st.button("📁 Full Report", key="cent_full_report"):
                    with st.spinner("Generating full investigation report..."):
                        try:
                            from visualization.graph_export import GraphExporter
                            db_path = str(project_root / "forensic_data.db")
                            exporter = GraphExporter(db_path=db_path)
                            report_path = exporter.generate_investigation_report(
                                case_id=selected_case,
                                top_n=top_n
                            )
                            if report_path and os.path.exists(report_path):
                                with open(report_path, 'r', encoding='utf-8') as f:
                                    report_html = f.read()
                                st.download_button(
                                    label="Download HTML Report",
                                    data=report_html,
                                    file_name=os.path.basename(report_path),
                                    mime="text/html",
                                    key="cent_dl_report"
                                )
                                st.success("Report generated successfully!")
                        except Exception as e:
                            st.error(f"Report generation failed: {e}")"""

replace = """                try:
                    from visualization.graph_export import GraphExporter
                    db_path = str(project_root / "forensic_data.db")
                    exporter = GraphExporter(db_path=db_path)
                    report_path = exporter.generate_investigation_report(
                        case_id=selected_case,
                        top_n=top_n
                    )
                    if report_path and os.path.exists(report_path):
                        with open(report_path, 'r', encoding='utf-8') as f:
                            report_html = f.read()
                        st.download_button(
                            label="📁 Full Report",
                            data=report_html,
                            file_name=os.path.basename(report_path),
                            mime="text/html",
                            key="cent_dl_report"
                        )
                except Exception as e:
                    st.error(f"Report generation failed: {e}")"""

if search in content:
    content = content.replace(search, replace)
    with open(filepath, 'w') as f:
        f.write(content)
    print("Full report anti-pattern fixed!")
else:
    print("Search block not found")
