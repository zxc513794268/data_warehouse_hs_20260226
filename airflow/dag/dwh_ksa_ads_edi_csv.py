from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")
curr_env = Variable.get("curr_env")  # 当前环境
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 10,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-ADS-EDI-CSV',
    default_args=default_args,
    schedule_interval="00 05 * * *",
    concurrency=6,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

table01 = "ads_view_account_capital_journal_info_sahm_csv"

spark_task01 = BashOperator(
    task_id=table01,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table01}.sh" + " {{ ds }} " + curr_env
)

start >>  spark_task01 >> end


######################################################################################################################################
table02 = "ads_sa_bss_report_trade_amount_edi_csv_di"

check_task02 = TableCheckOperator(
    task_id='tableCheck_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_bss_report_trade_amount_edi_di"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task02 = BashOperator(
    task_id=table02,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table02}.sh" + " {{ ds }} " + curr_env
)

start >> check_task02 >> spark_task02 >> end

# =======================================================================================================================

table03 = "ads_view_account_capital_journal_info_v_sahm_csv"

spark_task03 = BashOperator(
    task_id=table03,
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table03}.sh" + " {{ ds }} " + curr_env
)

start >> spark_task03 >> end


if __name__ == "__main__":
    dag.cli()
