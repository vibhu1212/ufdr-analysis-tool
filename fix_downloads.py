import sys

filepath = 'frontend/app.py'
with open(filepath, 'r') as f:
    content = f.read()

search = """            # Export section
            st.markdown('<div class="config-panel"><div class="panel-title">Export Results</div>', unsafe_allow_html=True)
            col1, col2, col3, col4 = st.columns(4)

            with col1:
                if st.button("📄 Export CSV", key="cent_export_csv"):
                    try:
                        from visualization.graph_export import GraphExporter
                        db_path = str(project_root / "forensic_data.db")
                        exporter = GraphExporter(db_path=db_path)
                        csv_path = exporter.export_centrality_scores(
                            case_id=selected_case,
                            format='csv',
                            top_n=top_n
                        )
                        if csv_path and os.path.exists(csv_path):
                            with open(csv_path, 'rb') as f:
                                st.download_button(
                                    label="Download CSV",
                                    data=f,
                                    file_name=os.path.basename(csv_path),
                                    mime="text/csv",
                                    key="cent_dl_csv"
                                )
                    except Exception as e:
                        st.error(f"Export failed: {e}")

            with col2:
                if st.button("📊 Export Excel", key="cent_export_excel"):
                    try:
                        from visualization.graph_export import GraphExporter
                        db_path = str(project_root / "forensic_data.db")
                        exporter = GraphExporter(db_path=db_path)
                        excel_path = exporter.export_centrality_scores(
                            case_id=selected_case,
                            format='excel',
                            top_n=top_n
                        )
                        if excel_path and os.path.exists(excel_path):
                            with open(excel_path, 'rb') as f:
                                st.download_button(
                                    label="Download Excel",
                                    data=f,
                                    file_name=os.path.basename(excel_path),
                                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                    key="cent_dl_excel"
                                )
                    except Exception as e:
                        st.error(f"Export failed: {e}")

            with col3:
                if st.button("📋 Export JSON", key="cent_export_json"):
                    try:
                        from visualization.graph_export import GraphExporter
                        db_path = str(project_root / "forensic_data.db")
                        exporter = GraphExporter(db_path=db_path)
                        json_path = exporter.export_centrality_scores(
                            case_id=selected_case,
                            format='json',
                            top_n=top_n
                        )
                        if json_path and os.path.exists(json_path):
                            with open(json_path, 'rb') as f:
                                st.download_button(
                                    label="Download JSON",
                                    data=f,
                                    file_name=os.path.basename(json_path),
                                    mime="application/json",
                                    key="cent_dl_json"
                                )
                    except Exception as e:
                        st.error(f"Export failed: {e}")"""

replace = """            # Export section
            st.markdown('<div class="config-panel"><div class="panel-title">Export Results</div>', unsafe_allow_html=True)
            col1, col2, col3, col4 = st.columns(4)

            with col1:
                try:
                    from visualization.graph_export import GraphExporter
                    db_path = str(project_root / "forensic_data.db")
                    exporter = GraphExporter(db_path=db_path)
                    csv_path = exporter.export_centrality_scores(
                        case_id=selected_case,
                        format='csv',
                        top_n=top_n
                    )
                    if csv_path and os.path.exists(csv_path):
                        with open(csv_path, 'rb') as f:
                            st.download_button(
                                label="📄 Export CSV",
                                data=f,
                                file_name=os.path.basename(csv_path),
                                mime="text/csv",
                                key="cent_dl_csv"
                            )
                except Exception as e:
                    st.error(f"Export failed: {e}")

            with col2:
                try:
                    from visualization.graph_export import GraphExporter
                    db_path = str(project_root / "forensic_data.db")
                    exporter = GraphExporter(db_path=db_path)
                    excel_path = exporter.export_centrality_scores(
                        case_id=selected_case,
                        format='excel',
                        top_n=top_n
                    )
                    if excel_path and os.path.exists(excel_path):
                        with open(excel_path, 'rb') as f:
                            st.download_button(
                                label="📊 Export Excel",
                                data=f,
                                file_name=os.path.basename(excel_path),
                                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                                key="cent_dl_excel"
                            )
                except Exception as e:
                    st.error(f"Export failed: {e}")

            with col3:
                try:
                    from visualization.graph_export import GraphExporter
                    db_path = str(project_root / "forensic_data.db")
                    exporter = GraphExporter(db_path=db_path)
                    json_path = exporter.export_centrality_scores(
                        case_id=selected_case,
                        format='json',
                        top_n=top_n
                    )
                    if json_path and os.path.exists(json_path):
                        with open(json_path, 'rb') as f:
                            st.download_button(
                                label="📋 Export JSON",
                                data=f,
                                file_name=os.path.basename(json_path),
                                mime="application/json",
                                key="cent_dl_json"
                            )
                except Exception as e:
                    st.error(f"Export failed: {e}")"""

if search in content:
    content = content.replace(search, replace)
    with open(filepath, 'w') as f:
        f.write(content)
    print("Download buttons anti-pattern fixed!")
else:
    print("Search block not found")
