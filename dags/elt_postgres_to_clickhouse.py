import logging
from datetime import datetime, timedelta
import psycopg2
from clickhouse_driver import Client
import subprocess

from airflow import DAG
from airflow.operators.python import PythonOperator

# Database credentials inside Docker network
POSTGRES_CONFIG = {
    "dbname": "app_db",
    "user": "de_user",
    "password": "de_password",
    "host": "de_postgres",
    "port": 5432
}

CLICKHOUSE_HOST = "de_clickhouse"

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def run_generator():
    logging.info("--- Execute generator.py ---")
    result = subprocess.run(
        ["python", "/opt/airflow/scripts/generator.py"],
        capture_output=True,
        text=True,
        check=True
    )
    logging.info(f"Call generator:\n{result.stdout}")


def sync_orders_incremental():
    """1. Incremental sync of order transactions from Postgres to ClickHouse"""
    pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
    pg_cursor = pg_conn.cursor()
    ch_client = Client(host=CLICKHOUSE_HOST)

    # Fetch high-watermark timestamp from ClickHouse
    max_date_res = ch_client.execute("SELECT max(created_at) FROM dwh.stg_orders")
    last_processed = max_date_res[0][0] or datetime(1970, 1, 1)

    # Fetch new records from Postgres
    pg_cursor.execute(
        "SELECT order_id, user_id, amount, created_at FROM orders WHERE created_at > %s",
        (last_processed,)
    )
    new_orders = pg_cursor.fetchall()

    if new_orders:
        ch_client.execute(
            "INSERT INTO dwh.stg_orders (order_id, user_id, amount, created_at) VALUES",
            new_orders
        )
        print(f"Successfully ingested {len(new_orders)} new orders.")
    else:
        print("No new orders found.")

    pg_conn.close()

def process_users_scd2():
    """2. Slowly Changing Dimension Type 2 (SCD2) logic for user relocation history"""
    pg_conn = psycopg2.connect(**POSTGRES_CONFIG)
    pg_cursor = pg_conn.cursor()
    ch_client = Client(host=CLICKHOUSE_HOST)

    # Fetch current user states from Postgres OLTP
    pg_cursor.execute("SELECT user_id, name, city, updated_at FROM users")
    pg_users = {row[0]: {"name": row[1], "city": row[2], "updated_at": row[3]} for row in pg_cursor.fetchall()}

    # Fetch active user records from ClickHouse DWH
    ch_active_users = ch_client.execute(
        "SELECT user_id, city FROM dwh.dim_users_scd2 WHERE is_current = 1"
    )
    ch_users_dict = {row[0]: row[1] for row in ch_active_users}

    now = datetime.now()

    for user_id, pg_data in pg_users.items():
        # Scenario A: Brand new user insertion
        if user_id not in ch_users_dict:
            ch_client.execute(
                """
                INSERT INTO dwh.dim_users_scd2 
                (user_id, name, city, valid_from, valid_to, is_current) 
                VALUES
                """,
                [(user_id, pg_data['name'], pg_data['city'], pg_data['updated_at'], None, 1)]
            )
            print(f"Inserted new user profile: {user_id} ({pg_data['name']}).")

        # Scenario B: User updated location (SCD2 record versioning)
        elif ch_users_dict[user_id] != pg_data['city']:
            # 1. Close active record
            ch_client.execute(
                f"""
                ALTER TABLE dwh.dim_users_scd2 
                UPDATE valid_to = '{now.strftime('%Y-%m-%d %H:%M:%S')}', is_current = 0 
                WHERE user_id = {user_id} AND is_current = 1
                """
            )
            # 2. Insert new current record
            ch_client.execute(
                """
                INSERT INTO dwh.dim_users_scd2 
                (user_id, name, city, valid_from, valid_to, is_current) 
                VALUES
                """,
                [(user_id, pg_data['name'], pg_data['city'], now, None, 1)]
            )
            print(f"SCD2 Update for User {user_id}: New Location -> {pg_data['city']}.")

    pg_conn.close()

# DAG Definition
with DAG(
    'elt_postgres_to_clickhouse',
    default_args=default_args,
    description='Incremental ELT pipeline with SCD Type 2 tracking',
    schedule_interval='50 16 * * *',
    catchup=False
) as dag:

    generate_data_task = PythonOperator(
        task_id='generate_mock_data',
        python_callable=run_generator,
    )

    task_sync_orders = PythonOperator(
        task_id='sync_orders_incremental',
        python_callable=sync_orders_incremental
    )

    task_process_scd2 = PythonOperator(
        task_id='process_users_scd2',
        python_callable=process_users_scd2
    )

    generate_data_task >> task_sync_orders >> task_process_scd2