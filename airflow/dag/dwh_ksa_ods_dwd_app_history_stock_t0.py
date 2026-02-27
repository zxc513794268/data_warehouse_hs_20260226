from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from utils.callback import success_callback
import os
from functools import partial

# 需修改变量-start
sqoop_script_dir = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
sync_type = Variable.get("sync_type")
os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
# 需修改变量-end

default_args = {
    'owner': 'airflow',
    'depends_on_past': True,
    'start_date': datetime(2020, 1, 1),
    'retries': 50,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
}
dag = DAG(
    'DWH-KSA-ODS-DWD-APP-HISTORY-STOCK-T0',
    default_args=default_args,
    schedule_interval="30 23 * * *",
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

conf_check = {
    'ods_ksa_oms_stock_trade_order_di': {'table': 'dwd_sas_trd_stock_trade_order_df', 'weight': 10}
    , 'ods_ksa_broker_security_basic_info_di': {'table': 'dwd_sas_var_security_basic_info_di', 'weight': 10}
}

for first_table in conf_check.keys():
    first_task_id = first_table + '_t0'
    second = conf_check.get(first_table)
    second_table = second.get('table')
    second_task_id = second_table + '_t0'
    weight = second.get('weight')
    first_task = BashOperator(
        task_id=first_task_id,
        dag=dag,
        priority_weight=int(weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {sqoop_script_dir}/{first_table}.sh" + " {{ next_ds }} " + f" {curr_env} {sync_type}"
    )
    second_task = BashOperator(
        task_id=second_task_id,
        dag=dag,
        priority_weight=int(weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {dwd_script_dir}/{second_table}.sh " + " {{ next_ds }} " + f" {curr_env} {sync_type}"
    )
    start >> first_task >> second_task >> end

if __name__ == "__main__":
    dag.cli()
