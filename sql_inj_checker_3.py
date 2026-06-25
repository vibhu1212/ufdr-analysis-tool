import sqlite3

def sanitize_table_name(name):
    # Only allow alphanumeric and underscore
    import re
    if not re.match(r'^[a-zA-Z0-9_]+$', name):
        raise ValueError(f"Invalid table name: {name}")
    return name

try:
    sanitize_table_name("users UNION SELECT 1, sql FROM sqlite_master")
except Exception as e:
    print(e)
