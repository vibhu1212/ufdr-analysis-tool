import sqlite3

def run():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE cases (id INT)')
    db.execute('CREATE TABLE cases_two (id INT)')

    table = 'cases, cases_two'
    try:
        cur = db.cursor()
        print("Data:", cur.execute(f"SELECT * FROM {table}").fetchall())
    except Exception as e:
        print("Error:", e)

    table = 'cases JOIN cases_two ON cases.id = cases_two.id'
    try:
        cur = db.cursor()
        print("Data2:", cur.execute(f"SELECT * FROM {table}").fetchall())
    except Exception as e:
        print("Error2:", e)

run()
