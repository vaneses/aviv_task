from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator


with DAG(
    dag_id="aviv_task_data",
    start_date=datetime(2026, 3, 30),
    schedule="@daily",
    catchup=False,
    tags=["listings"],
) as dag:

    load_contacts = EmptyOperator(task_id="load_contacts")
    load_listings = EmptyOperator(task_id="load_listings")

    check_contacts = EmptyOperator(task_id="check_contacts")
    check_listings = EmptyOperator(task_id="check_listings")

    copy_contacts_to_stg = EmptyOperator(task_id="copy_contacts_to_stg")
    copy_listings_to_stg = EmptyOperator(task_id="copy_listings_to_stg")

    calc_listings_actual = EmptyOperator(task_id="calc_listings_actual")
    calc_listing_prices = EmptyOperator(task_id="calc_listing_prices")
    calc_agents_ranking = EmptyOperator(task_id="calc_agents_ranking")

    load_contacts >> check_contacts >> copy_contacts_to_stg
    load_listings >> check_listings >> copy_listings_to_stg

    copy_listings_to_stg >> calc_listings_actual
    copy_listings_to_stg >> calc_listing_prices
    copy_contacts_to_stg >> calc_agents_ranking
    copy_listings_to_stg >> calc_agents_ranking