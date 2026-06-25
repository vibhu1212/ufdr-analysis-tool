with open('frontend/app.py', 'r') as f:
    lines = f.readlines()
for i, line in enumerate(lines):
    if 'st.button' in line:
        print(f'{i+1}: {line.strip()}')
