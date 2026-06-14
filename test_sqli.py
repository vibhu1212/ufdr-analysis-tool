import sqlite3
from database.query_executor import ForensicQueries, SQLValidator

validator = SQLValidator()

case_id = "' OR 1=1 OR '"
sql = ForensicQueries.get_call_summary(case_id)
print(f"Generated SQL: {sql}")
is_valid, err = validator.validate(sql)
print(f"Is valid: {is_valid}, Error: {err}")
