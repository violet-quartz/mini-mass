import hashlib
import json
import secrets
from pathlib import Path

OUTPUT_PATH = Path(__file__).resolve().parents[1] / "gateway" / "digest_map.json"


def generate_api_key() -> str:
    return secrets.token_urlsafe(32)


def generate_digest(api_key: str) -> str:
    return hashlib.sha256(api_key.encode()).hexdigest()


def main():
    keys = {f"tenant_{i:02d}": generate_api_key() for i in range(1, 11)}
    tenants = {generate_digest(key): tenant for tenant, key in keys.items()}

    try:
        with OUTPUT_PATH.open("x", encoding="utf-8") as file:
            json.dump(tenants, file, indent=2)
            file.write("\n")
    except FileExistsError:
        raise SystemExit(f"Refusing to overwrite existing keys in {OUTPUT_PATH}")

    for tenant, key in keys.items():
        print(f"{tenant} API_KEY=sk-{key}")


if __name__ == "__main__":
    main()
