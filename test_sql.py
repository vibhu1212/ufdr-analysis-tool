import sqlite3

def run():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE cases (id INT)')

    # Test valid
    table = 'cases'
    db.execute(f'PRAGMA table_info({table})')
    print("Valid done")

    # Test invalid table
    table = 'cases; DROP TABLE cases'
    try:
        db.executescript(f'PRAGMA table_info({table})')
        print(db.execute('SELECT * FROM sqlite_master').fetchall())
    except Exception as e:
        print("Error:", e)

run()
