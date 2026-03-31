from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator


with DAG(
    dag_id="aviv_task_calc_data",
    start_date=datetime(2026, 3, 30),
    schedule="@daily",
    catchup=False,
    tags=["listings"],
) as dag:

    agents_ranking = EmptyOperator(task_id="agents_ranking")
    city_popularity = EmptyOperator(task_id="city_popularitg")
    month_dynamic = EmptyOperator(task_id="month_dynamic")
    property_type_and_regions = EmptyOperator(task_id="property_type_and_regions")

