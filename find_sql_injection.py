import os
os.system("grep -rnE \"execute.*%.*|execute.*f['\\\"]|execute.*format\" . --include=\"*.py\"")
