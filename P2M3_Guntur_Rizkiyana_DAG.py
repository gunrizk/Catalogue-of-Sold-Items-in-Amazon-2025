'''
=================================================
Milestone 3

Nama  : Guntur Rizkiyana Muhammad
Batch : CODA-023-RMT

Amazon Sales Data 2025 ETL Process

1. extract   : Get data from Kaggle                      
2. transform : Clean data using code from exploration 
3. load      : Upload table to MongoDB

Before run for the first time, make sure to create new database (amazon_2025) and new collection (sales_catalogue)
=================================================
'''
import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

SCRIPTS = "/workspace/scripts"

with DAG(
    dag_id="amazon_sales_data_2025_etl",
    start_date=pendulum.datetime(2024, 11, 1, tz="Asia/Jakarta"),
    schedule="10,20,30 9 * * 6",
    catchup=False,
    max_active_runs=1,                    # to avoid 2 Spark job run at the same time
) as dag:

    extract = BashOperator(task_id="extract", bash_command=f"python {SCRIPTS}/extract.py")
    transform = BashOperator(task_id="transform", bash_command=f"python {SCRIPTS}/transform.py")
    load = BashOperator(task_id="load", bash_command=f"python {SCRIPTS}/load.py")

    extract >> transform >> load
