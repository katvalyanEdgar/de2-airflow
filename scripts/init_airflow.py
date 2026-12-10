"""Idempotent initialization; do not print the admin password."""
import json
import os
import subprocess

subprocess.run(["airflow", "db", "migrate"], check=True)
result = subprocess.run(["airflow", "users", "list", "--output", "json"],
                        check=True, capture_output=True, text=True)
# Airflow may write startup warnings before the JSON output.
users = json.loads(result.stdout[result.stdout.index("["):])
username = os.environ["AIRFLOW_ADMIN_USER"]
if not any(user["username"] == username for user in users):
    subprocess.run([
        "airflow", "users", "create", "--username", username,
        "--password", os.environ["AIRFLOW_ADMIN_PASSWORD"],
        "--firstname", "Homework", "--lastname", "Admin", "--role", "Admin",
        "--email", "admin@example.invalid",
    ], check=True)
