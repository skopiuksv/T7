FROM apache/airflow:2.9.1

RUN pip install --no-cache-dir \
    pymongo==4.7.2 \
    apache-airflow-providers-mongo==4.0.0
