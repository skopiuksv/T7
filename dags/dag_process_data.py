import os
import re
import pandas as pd
from datetime import datetime

from airflow import DAG, Dataset
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

INPUT_FILE = '/opt/airflow/data/tiktok_google_play_reviews.csv'
OUTPUT_FILE = '/opt/airflow/data/processed_reviews.csv'

processed_dataset = Dataset(OUTPUT_FILE)


def check_file_empty():
    if os.path.getsize(INPUT_FILE) == 0:
        return 'log_empty_file'
    return 'transform.replace_nulls'


def replace_nulls():
    df = pd.read_csv(INPUT_FILE)
    df = df.fillna('-')
    df.to_csv(OUTPUT_FILE, index=False)


def sort_by_date():
    df = pd.read_csv(OUTPUT_FILE)
    df['at'] = pd.to_datetime(df['at'], errors='coerce')
    df = df.sort_values('at').reset_index(drop=True)
    df.to_csv(OUTPUT_FILE, index=False)


def clean_content():
    df = pd.read_csv(OUTPUT_FILE)

    emoji_pattern = re.compile(
        "["
        u"\U0001F600-\U0001F64F"
        u"\U0001F300-\U0001F5FF"
        u"\U0001F680-\U0001F9FF"
        u"\U0001FA00-\U0001FAFF"
        u"\U00002600-\U000027BF"
        u"\U0001F1E0-\U0001F1FF"
        u"\U00002700-\U000027BF"
        u"\U000024C2-\U0001F251"
        "]+",
        flags=re.UNICODE
    )

    def clean_text(text):
        if not isinstance(text, str) or text == '-':
            return text
        text = emoji_pattern.sub('', text)
        text = re.sub(r'[^\w\s.,!?;:\'"()\-]', '', text)
        return text.strip()

    df['content'] = df['content'].apply(clean_text)
    df.to_csv(OUTPUT_FILE, index=False)


with DAG(
    dag_id='dag_process_data',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['task7'],
) as dag:

    wait_for_file = FileSensor(
        task_id='wait_for_file',
        filepath=INPUT_FILE,
        poke_interval=10,
        timeout=300,
        mode='poke',
    )

    check_file = BranchPythonOperator(
        task_id='check_file',
        python_callable=check_file_empty,
    )

    log_empty_file = BashOperator(
        task_id='log_empty_file',
        bash_command='echo "[$(date)] File {{ params.file }} is empty, skipping processing."',
        params={'file': INPUT_FILE},
    )

    with TaskGroup(group_id='transform') as transform_group:
        task_replace_nulls = PythonOperator(
            task_id='replace_nulls',
            python_callable=replace_nulls,
        )
        task_sort_by_date = PythonOperator(
            task_id='sort_by_date',
            python_callable=sort_by_date,
        )
        task_clean_content = PythonOperator(
            task_id='clean_content',
            python_callable=clean_content,
            outlets=[processed_dataset],
        )
        task_replace_nulls >> task_sort_by_date >> task_clean_content

    wait_for_file >> check_file
    check_file >> log_empty_file
    check_file >> task_replace_nulls
