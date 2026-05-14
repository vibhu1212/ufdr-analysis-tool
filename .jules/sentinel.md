## 2025-05-14 - Fix SQL injection in database upload component
**Vulnerability:** SQL injection via unvalidated SQLite table names from uploaded database.
**Learning:** Table names were dynamically interpolated into `PRAGMA table_info` and `SELECT` statements using python f-strings without verification, allowing arbitrary SQLite injection if a malicious `.ufdr` containing malformed table names was uploaded.
**Prevention:** Always validate dynamically extracted schema identifiers using `.isidentifier()` to ensure they are alphanumeric/underscores before interpolation, and wrap them in double quotes `"{table}"` to safely escape valid but restricted keywords.
