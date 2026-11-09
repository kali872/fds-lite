"""Append missing MySQL settings without replacing existing credentials.

No external packages. Never prints secret values.
"""
import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    path = ROOT / ".env"
    if not path.is_file():
        raise SystemExit("Missing .env: follow the README first-time setup first")
    original = path.read_text(encoding="utf-8")
    present = set()
    for line in original.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        key = key.removeprefix("export ").strip()
        if key.startswith("MYSQL_") and value.strip() in {"", "''", '""'}:
            raise SystemExit(f"Set the existing empty {key} before continuing")
        present.add(key)
    defaults = {
        "MYSQL_DATABASE": "fds_lite",
        "MYSQL_USER": "fds",
        "MYSQL_PASSWORD": secrets.token_hex(24),
        "MYSQL_ROOT_PASSWORD": secrets.token_hex(24),
        "MYSQL_HOST_PORT": "13306",
    }
    missing = {key: value for key, value in defaults.items() if key not in present}
    if not missing:
        print("MySQL settings already exist; nothing changed")
        return
    addition = ("" if original.endswith("\n") else "\n")
    addition += "\n# MySQL connection settings\n"
    addition += "".join(f"{key}={value}\n" for key, value in missing.items())
    os.chmod(path, 0o600)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(addition)
    print("Added missing MySQL settings; existing values preserved; credentials not displayed")


if __name__ == "__main__":
    main()
