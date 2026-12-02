"""Clean the collected apartment dataset and publish it to personal PostgreSQL."""

import logging
from contextlib import closing
from io import StringIO

import pendulum
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import sql

from flats_cleaning import clean_flats, read_flats


SOURCE = "flats_buildings"
TARGET = "flats_buildings_clean"
LOGGER = logging.getLogger(__name__)


@dag(
    dag_id="clean_flats_buildings",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["mle", "postgres"],
)
def clean_flats_buildings():
    @task
    def clean_and_save():
        schema = Variable.get("mle_output_schema", default_var="public")
        source = sql.Identifier(schema, SOURCE)
        target = sql.Identifier(schema, TARGET)
        hook = PostgresHook(postgres_conn_id="personal_postgres")

        with closing(hook.get_conn()) as connection, connection, connection.cursor() as cursor:
            dataset = read_flats(cursor, source)
            cleaned, report = clean_flats(dataset)
            if cleaned.empty or not cleaned["flat_id"].is_unique:
                raise ValueError("The cleaned dataset must be nonempty and have unique flat IDs")

            cursor.execute(sql.SQL("CREATE TABLE IF NOT EXISTS {} (LIKE {})").format(
                target, source
            ))
            cursor.execute(sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(target))
            cursor.execute(sql.SQL("DELETE FROM {}").format(target))
            columns = sql.SQL(", ").join(map(sql.Identifier, cleaned.columns))
            copy_query = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV)").format(
                target, columns
            )
            with StringIO() as rows:
                cleaned.to_csv(rows, header=False, index=False)
                rows.seek(0)
                cursor.copy_expert(copy_query.as_string(cursor), rows)
            cursor.execute(sql.SQL("SELECT count(*) FROM {}").format(target))
            stored_rows, = cursor.fetchone()
            if stored_rows != len(cleaned):
                raise ValueError("The number of saved rows differs from the number cleaned")

        LOGGER.info("Saved clean dataset to %s.%s. Cleaning report: %s", schema, TARGET, report.to_dict())

    clean_and_save()


clean_flats_buildings_dag = clean_flats_buildings()
