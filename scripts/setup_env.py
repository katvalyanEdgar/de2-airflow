"""Generate local credentials without printing or overwriting secrets."""
import base64
import os
from pathlib import Path
import secrets

root = Path(__file__).resolve().parents[1]
path = root / ".env"
existing = {}
if path.exists():
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            existing[key.strip()] = value.strip()
values = {
        "AIRFLOW_UID": str(os.getuid() if hasattr(os, "getuid") else 50000),
        "AIRFLOW_PORT": "8082",
        "AIRFLOW_ADMIN_USER": "admin",
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_hex(16),
        "AIRFLOW_DB_PASSWORD": secrets.token_hex(16),
        "WAREHOUSE_PASSWORD": secrets.token_hex(16),
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
        "AIRFLOW_SECRET_KEY": secrets.token_hex(32),
}
missing = {key: value for key, value in values.items() if key not in existing}
if missing:
    with path.open("a", encoding="utf-8") as stream:
        stream.write("\n" + "".join(f"{key}={value}\n" for key, value in missing.items()))
    print("Added missing .env settings; existing values preserved. Passwords are in .env.")
else:
    print(".env already configured; left unchanged.")
