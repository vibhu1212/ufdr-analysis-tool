import sqlite3

# Test if we can parameterize table name in PRAGMA table_info
conn = sqlite3.connect(':memory:')
cursor = conn.cursor()

cursor.execute("CREATE TABLE users (id INTEGER, name TEXT)")

try:
    cursor.execute("PRAGMA table_info(?)", ("users",))
    print("Parameterized PRAGMA works!")
    print(cursor.fetchall())
except Exception as e:
    print("Parameterized PRAGMA failed:", e)

try:
    # Another way to check table columns
    cursor.execute("SELECT name FROM pragma_table_info(?)", ("users",))
    print("\nParameterized pragma_table_info works!")
    print(cursor.fetchall())
except Exception as e:
    print("Parameterized pragma_table_info failed:", e)

try:
    cursor.execute("SELECT * FROM ?", ("users",))
    print("\nParameterized SELECT * works!")
except Exception as e:
    print("Parameterized SELECT * failed:", e)
