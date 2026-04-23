import pandas as pd
from datetime import datetime

from airflow import DAG, Dataset
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

OUTPUT_FILE = '/opt/airflow/data/processed_reviews.csv'
processed_dataset = Dataset(OUTPUT_FILE)


def load_to_mongodb():
    from pymongo import MongoClient

    conn = BaseHook.get_connection('mongo_default')
    client = MongoClient(
        host=conn.host,
        port=int(conn.port),
        username=conn.login,
        password=conn.password,
    )

    db = client['airflow_data']
    collection = db['reviews']

    df = pd.read_csv(OUTPUT_FILE)
    records = df.to_dict(orient='records')

    collection.delete_many({})
    collection.insert_many(records)

    print(f"Loaded {len(records)} records into MongoDB collection 'reviews'")
    client.close()


with DAG(
    dag_id='dag_load_mongo',
    start_date=datetime(2024, 1, 1),
    schedule=[processed_dataset],
    catchup=False,
    tags=['task7'],
) as dag:

    load_data = PythonOperator(
        task_id='load_to_mongodb',
        python_callable=load_to_mongodb,
    )
