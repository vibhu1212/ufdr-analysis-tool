#!/bin/bash
python3 -m streamlit run frontend/app.py --server.port 8501 --server.address 0.0.0.0 > streamlit_out.log 2>&1 &
echo $! > streamlit.pid
