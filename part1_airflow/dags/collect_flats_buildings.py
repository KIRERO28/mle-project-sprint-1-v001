"""Collect the apartment and building attributes in the personal PostgreSQL database."""

import logging

import pendulum
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import sql

CONNECTION_ID = "personal_postgres"
DATASET = "flats_buildings"
FLATS_STAGE = "_mle_sprint1_flats"
BUILDINGS_STAGE = "_mle_sprint1_buildings"
DATASET_STAGE = "_mle_sprint1_flats_buildings"

COLLECT = sql.SQL("""
    SELECT
        f.id AS flat_id,
        f.building_id,
        f.floor,
        f.kitchen_area,
        f.living_area,
        f.rooms,
        f.is_apartment,
        f.studio,
        f.total_area,
        f.price,
        b.build_year,
        b.building_type_int,
        b.latitude,
        b.longitude,
        b.ceiling_height,
        b.flats_count,
        b.floors_total,
        b.has_elevator
    FROM {flats} AS f
    LEFT JOIN {buildings} AS b ON b.id = f.building_id
""")

logger = logging.getLogger(__name__)


def source_table(name):
    schema = Variable.get("mle_source_schema", default_var="public")
    return sql.Identifier(schema, name)


def output_table(name):
    schema = Variable.get("mle_output_schema", default_var="public")
    return sql.Identifier(schema, name)


def postgres():
    return PostgresHook(postgres_conn_id=CONNECTION_ID).get_conn()


@dag(
    dag_id="collect_flats_buildings",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["mle", "postgres"],
)
def collect_flats_buildings():
    @task
    def create_table():
        query = COLLECT.format(flats=source_table("flats"), buildings=source_table("buildings"))
        with postgres() as connection, connection.cursor() as cursor:
            cursor.execute(
                sql.SQL("CREATE TABLE IF NOT EXISTS {} AS {} WITH NO DATA").format(
                    output_table(DATASET), query
                )
            )

    @task
    def extract():
        with postgres() as connection, connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            for source, stage in (("flats", FLATS_STAGE), ("buildings", BUILDINGS_STAGE)):
                cursor.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(output_table(stage)))
                cursor.execute(
                    sql.SQL("CREATE TABLE {} AS SELECT * FROM {}").format(
                        output_table(stage), source_table(source)
                    )
                )

    @task
    def transform():
        flats = output_table(FLATS_STAGE)
        buildings = output_table(BUILDINGS_STAGE)
        dataset = output_table(DATASET_STAGE)
        with postgres() as connection, connection.cursor() as cursor:
            cursor.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(dataset))
            cursor.execute(
                sql.SQL("CREATE TABLE {} AS {}").format(
                    dataset, COLLECT.format(flats=flats, buildings=buildings)
                )
            )
            cursor.execute(
                sql.SQL("SELECT (SELECT count(*) FROM {}), (SELECT count(*) FROM {})").format(
                    flats, dataset
                )
            )
            flats_count, dataset_count = cursor.fetchone()
            if flats_count != dataset_count:
                raise ValueError(f"Expected {flats_count} apartment rows, found {dataset_count}")
            if flats_count == 0:
                raise ValueError("The source apartments table is empty")
            logger.info("Prepared %s apartment rows", dataset_count)

    @task
    def load():
        dataset = output_table(DATASET)
        with postgres() as connection, connection.cursor() as cursor:
            cursor.execute(sql.SQL("DELETE FROM {}").format(dataset))
            cursor.execute(
                sql.SQL("INSERT INTO {} SELECT * FROM {}").format(
                    dataset, output_table(DATASET_STAGE)
                )
            )
            logger.info("Loaded %s apartment rows into %s", cursor.rowcount, DATASET)
            for stage in (DATASET_STAGE, FLATS_STAGE, BUILDINGS_STAGE):
                cursor.execute(sql.SQL("DROP TABLE {}").format(output_table(stage)))

    create_table() >> extract() >> transform() >> load()


collect_flats_buildings_dag = collect_flats_buildings()
