import os
import pathlib
import secrets


def get_runtime_secret(name: str, fallback_random: bool = True) -> str:
    env_val = os.environ.get(name, "").strip()
    if env_val:
        return env_val

    runtime_file = pathlib.Path(os.environ.get("RUNTIME_SECRETS_FILE", "/secrets/runtime.env"))
    if runtime_file.exists():
        for line in runtime_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == name and v.strip():
                return v.strip()

    return secrets.token_urlsafe(32) if fallback_random else ""
