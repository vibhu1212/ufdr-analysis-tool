import sys
from pathlib import Path
import os
import streamlit as st

sys.path.append(os.getcwd())

# test syntax
import py_compile
try:
    py_compile.compile('frontend/app.py', doraise=True)
    print("Syntax OK")
except Exception as e:
    print(f"Syntax Error: {e}")
