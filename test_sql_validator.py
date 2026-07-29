import sys
import os
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))
from database.sql_validator import SQLValidator

validator = SQLValidator()
sql = "SELECT sender_raw FROM messages WHERE case_id=:case_id AND text LIKE :search_term LIMIT 10;"
is_valid, error = validator.validate(sql)
print(f"Valid: {is_valid}, Error: {error}")
