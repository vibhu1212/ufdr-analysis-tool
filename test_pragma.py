import sqlite3
db = sqlite3.connect(':memory:')
db.execute('CREATE TABLE cases (id INT)')
print("No quote:", len(db.execute('PRAGMA table_info(cases)').fetchall()))
print("Single:", len(db.execute("PRAGMA table_info('cases')").fetchall()))
print("Double:", len(db.execute('PRAGMA table_info("cases")').fetchall()))
