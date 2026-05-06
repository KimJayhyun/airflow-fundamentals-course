from airflow.sdk import dag, task
import csv
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
import requests
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime

# from airflow.providers.standard.operators.python import PythonOperator


# def _extract_user(ti):
#     # fake_users = ti.xcom_pull(task_ids="is_api_available")

#     response = requests.get("https://jsonplaceholder.typicode.com/users")
#     fake_users = response.json()
#     fake_user = fake_users[0]

#     return {
#         "id": fake_user["id"],
#         "firstname": fake_user["name"].split()[0],
#         "lastname": fake_user["name"].split()[1],
#         "email": fake_user["email"],
#     }


@dag
def user_processing():
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="postgres",
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            id INT PRIMARY KEY,
            firstname VARCHAR(255),
            lastname VARCHAR(255),
            email VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );""",
    )

    # poke interval: run sensor every 30 seconds
    # timeout: if the sensor does not return True within 5 minutes, it will fail
    @task.sensor(poke_interval=30, timeout=300)
    def is_api_available() -> PokeReturnValue:
        response = requests.get("https://jsonplaceholder.typicode.com/users")
        if response.status_code == 200:
            condition = True
            fake_users = response.json()
        else:
            condition = False
            fake_users = None
        return PokeReturnValue(is_done=condition, xcom_value=fake_users)

    # extract_user = PythonOperator(
    #     task_id="extract_user",
    #     python_callable=_extract_user,
    # )

    @task
    def extract_user(fake_users):
        fake_user = fake_users[0]
        return {
            "id": fake_user["id"],
            "firstname": fake_user["name"].split()[0],
            "lastname": fake_user["name"].split()[1],
            "email": fake_user["email"],
        }

    @task
    def process_user(user_info):
        user_info["created_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with open("/tmp/user_info.csv", "w", newline="") as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=user_info.keys())
            writer.writeheader()
            writer.writerow(user_info)

    @task
    def store_user():
        hook = PostgresHook(postgres_conn_id="postgres")
        hook.copy_expert(
            sql="COPY users FROM STDIN WITH CSV HEADER",
            filename="/tmp/user_info.csv",
        )

    process_user(extract_user(create_table >> is_api_available())) >> store_user()


user_processing()
