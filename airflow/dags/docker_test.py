import os
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1
}

with DAG(
    dag_id="docker_test",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:

    run_docker_task = DockerOperator(
        task_id="run_ubuntu",
        image="ubuntu:latest",
        container_name="airflow_docker_test",
        api_version="auto",
        auto_remove="success",
        command="echo 'Hello from Docker!'",
        docker_url=f"tcp://{os.getenv('DOCKER_PROXY_CONTAINER')}:2375",
        network_mode="bridge",
    )

    run_docker_task
