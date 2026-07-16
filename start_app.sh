#!/bin/bash
streamlit run frontend/app.py --server.port 8501 > streamlit.log 2>&1 &
