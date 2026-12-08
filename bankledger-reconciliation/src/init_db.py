import os
from pathlib import Path
import pymysql


def main() -> None:
    env_path = Path(".env")
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())

    conn = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        autocommit=True,
    )

    sql_script = Path("sql/01_schema.sql").read_text(encoding="utf-8")
    statements = [s.strip() for s in sql_script.split(";") if s.strip()]

    try:
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt)
    finally:
        conn.close()

    print("Base de datos bankledger y tablas creadas correctamente.")


if __name__ == "__main__":
    main()