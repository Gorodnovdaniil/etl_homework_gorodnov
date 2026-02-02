#!/usr/bin/env python3

from airflow import DAG
from airflow.operators.python import PythonOperator
import json
from datetime import datetime
import psycopg2

def transform_and_load():
    pets = {
        "pets": [
            {
                "name": "Purrsloud",
                "species": "Cat",
                "favFoods": ["wet food", "dry food", "<strong>any</strong> food"],
                "birthYear": 2016,
                "photo": "https://learnwebcode.github.io/json-example/images/cat-2.jpg"
            },
            {
                "name": "Barksalot",
                "species": "Dog",
                "birthYear": 2008,
                "photo": "https://learnwebcode.github.io/json-example/images/dog-1.jpg"
            },
            {
                "name": "Meowsalot",
                "species": "Cat",
                "favFoods": ["tuna", "catnip", "celery"],
                "birthYear": 2012,
                "photo": "https://learnwebcode.github.io/json-example/images/cat-1.jpg"
            }
        ]
    }

    conn = psycopg2.connect(
        dbname="airflow",
        user="airflow",
        password="airflow",
        host="postgres",
        port="5432"
    )

    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS json_data;")
    cur.execute("DROP TABLE IF EXISTS norm_data;")
    cur.execute("CREATE TABLE json_data(id serial primary key, json_data jsonb);")
    cur.execute("INSERT INTO json_data (json_data) VALUES (%s);", (json.dumps(pets),))
    cur.execute("CREATE TABLE norm_data AS SELECT elem->>'name' AS name, elem->>'species' AS species, elem->>'birthYear' AS birth_year FROM json_data, jsonb_array_elements(json_data->'pets') AS elem;")
    cur.execute("SELECT COUNT(*) as total_pets FROM norm_data;")
    cur.execute("SELECT * FROM norm_data;")

    version = cur.fetchall()
    print(version)
    conn.close()

dag = DAG(
    dag_id='transform_json_to_table',
    start_date=datetime(2024, 2, 3),
    schedule=None,
    catchup=False
)

task = PythonOperator(
    task_id='transform_and_load_task',
    python_callable=transform_and_load,
    dag=dag
)
