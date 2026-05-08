with open("frontend/components/chat_interface.py", "r") as f:
    content = f.read()

content = content.replace("import sys\n", "")
content = content.replace("        x_label = \"Date\"", "        # x_label = \"Date\"")
content = content.replace("        x_label = \"Time (Hourly)\"", "        # x_label = \"Time (Hourly)\"")

with open("frontend/components/chat_interface.py", "w") as f:
    f.write(content)
