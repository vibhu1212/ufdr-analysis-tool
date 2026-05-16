import sqlite3

def run():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE cases (id INT)')

    # What if it's SELECT * FROM {table}?
    table = "cases; DROP TABLE cases; --"
    try:
        db.execute(f"SELECT * FROM {table}")
        print("Dropped:", db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall())
    except Exception as e:
        print("Error:", e)


run()
