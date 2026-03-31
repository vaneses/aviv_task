from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator


with DAG(
    dag_id="aviv_task_load_data",
    start_date=datetime(2026, 3, 30),
    schedule="@daily",
    catchup=False,
    tags=["listings"],
) as dag:

    load_contacts = EmptyOperator(task_id="load_contacts")
    load_listings = EmptyOperator(task_id="load_listings")

    check_contacts = EmptyOperator(task_id="check_contacts")
    check_listings = EmptyOperator(task_id="check_listings")

    contacts_to_stg = EmptyOperator(task_id="contacts_to_stg")
    listings_actual_to_stg = EmptyOperator(task_id="listings_actual_to_stg")
    listing_prices_to_stg = EmptyOperator(task_id="listing_prices_to_stg")

    load_contacts >> check_contacts >> contacts_to_stg
    load_listings >> check_listings >> listing_prices_to_stg
    check_listings >> listings_actual_to_stg
