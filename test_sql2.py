import sqlite3

def run():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE cases (id INT)')

    table = 'cases) --'
    try:
        cur = db.cursor()
        cur.executescript(f"PRAGMA table_info({table})")
        print("Done")
    except Exception as e:
        print("Error:", e)

    # What if it's SELECT * FROM {table}?
    table = "cases; DROP TABLE cases; --"
    try:
        db.executescript(f"SELECT * FROM {table}")
        print("Dropped:", db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall())
    except Exception as e:
        print("Error2:", e)


run()
