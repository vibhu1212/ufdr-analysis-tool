import os
os.system('grep -rnw -i "sql" . | grep -v "\.db" | grep -v "\.db-shm" | grep -v "\.db-wal" | grep -i "format(" | head -n 20')
