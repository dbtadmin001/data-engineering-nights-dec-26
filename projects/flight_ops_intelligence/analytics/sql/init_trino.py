"""Apply the local Trino analytics DDL without requiring a separate CLI image."""

import os
from pathlib import Path

from trino.dbapi import connect


def main() -> None:
    sql = Path("/sql/00_views.sql").read_text(encoding="utf-8")
    statements = [statement.strip() for statement in sql.split(";") if statement.strip()]
    connection = connect(
        host="flight-trino",
        port=8080,
        user=os.getenv("TRINO_ADMIN_USER", "flight_admin"),
        http_scheme="http",
    )
    cursor = connection.cursor()
    for statement in statements:
        cursor.execute(statement)
        cursor.fetchall()
    print(f"Applied {len(statements)} Trino analytics statements.")


if __name__ == "__main__":
    main()
