"""Export the cleaned PostgreSQL table, using the existing Airflow connection."""
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile

from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import sql


def main():
    dataset = Path(__file__).resolve().parents[1] / "data/flats_buildings_clean.csv"
    dataset.parent.mkdir(exist_ok=True)
    table = sql.Identifier(Variable.get("mle_output_schema", default_var="public"), "flats_buildings_clean")
    hook = PostgresHook(postgres_conn_id="personal_postgres")
    with closing(hook.get_conn()) as connection, connection, connection.cursor() as cursor:
        cursor.execute(sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(table))
        if not cursor.fetchone()[0]:
            raise ValueError("The cleaned PostgreSQL table is empty")
        query = sql.SQL(
            "COPY (SELECT * FROM {} ORDER BY flat_id) TO STDOUT WITH (FORMAT CSV, HEADER)"
        ).format(table)
        with NamedTemporaryFile(dir=dataset.parent, mode="wb", delete=False) as export:
            temp = Path(export.name)
            try:
                cursor.copy_expert(query.as_string(cursor), export)
                export.close()
                temp.replace(dataset)
            finally:
                temp.unlink(missing_ok=True)
    print(f"Exported {dataset.name}")


if __name__ == "__main__":
    main()
