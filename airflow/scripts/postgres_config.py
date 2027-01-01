import os
import re


def postgres_user() -> str:
    user = os.getenv("POSTGRES_USER", "airflow")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", user):
        raise ValueError("POSTGRES_USER must be a simple SQL identifier.")
    return user
