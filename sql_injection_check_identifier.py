import re

def sanitize_identifier(identifier: str) -> str:
    """Sanitize SQLite identifier (table or column name) to prevent SQL injection"""
    # SQLite identifiers can contain alphanumeric chars and underscores
    # Reject any identifier with other characters
    if not re.match(r'^[a-zA-Z0-9_]+$', identifier):
        raise ValueError(f"Invalid identifier: {identifier}")
    return identifier

print(sanitize_identifier("users"))
try:
    print(sanitize_identifier("users UNION SELECT * FROM other_table"))
except ValueError as e:
    print(e)
