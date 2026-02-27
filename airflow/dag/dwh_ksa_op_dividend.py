from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from airflow.operators.datacheck import DataCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
ads_script_dir = Variable.get("ads_script")
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 10, 9),
    'retries': 6,
    'retry_delay': timedelta(minutes=1),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13787134849'],
    'on_success_callback': success_callback,
}
dag = DAG(
    'DWH-KSA-OP-SAHM-DIVIDEND',
    default_args=default_args,
    schedule_interval="15 18 * * *",
    concurrency=8,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)
end = DummyOperator(
    task_id='end',
    dag=dag
)

sh_file = "ads_get_sahm_dividend"

sahm_dividend_loader = BashOperator(
    task_id=sh_file,
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{sh_file}.sh" + " {{ next_ds }} "
)

start >> sahm_dividend_loader >> end
