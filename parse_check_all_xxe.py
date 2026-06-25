import os
print("Checking for defusedxml in requirements:")
os.system('grep -i defusedxml requirements.txt || true')

print("\nChecking for resolve_entities=False in lxml iterparse:")
os.system("grep -A 2 -B 2 -rn 'iterparse' . | grep -i resolve || true")
