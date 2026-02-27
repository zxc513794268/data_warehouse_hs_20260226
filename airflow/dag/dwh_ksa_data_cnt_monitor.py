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
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
template_dir = Variable.get("template_dir")
curr_env = Variable.get("curr_env")  # 当前环境
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-DATA-CNT-MONITOR',
    default_args=default_args,
    schedule_interval="40 00 * * *",
    concurrency=4,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)
check_dwd_settlement = ExternalTaskSensor(
    task_id='check_dwd_settlement',
    external_dag_id='DWH-KSA-ODS-DWD-SETTLEMENT',
    external_task_id='end',
    execution_delta=timedelta(minutes=35),
    timeout=600,
    allowed_states=['success', 'skipped'],
    mode='reschedule',
    retries=150,
    check_existence=True,
    dag=dag
)

check_dwd_no_settlement = ExternalTaskSensor(
    task_id='check_dwd_no_settlement',
    external_dag_id='DWH-KSA-ODS-DWD-NO-SETTLEMENT',
    external_task_id='end',
    execution_delta=timedelta(minutes=35),
    timeout=600,
    allowed_states=['success', 'skipped'],
    mode='reschedule',
    retries=150,
    check_existence=True,
    dag=dag
)

check_dwd_hq_minutes = ExternalTaskSensor(
    task_id='check_dwd_hq_minutes',
    external_dag_id='DWH-KSA-ODS-DWD-HQ-MINUTES-DATA',
    external_task_id='end',
    execution_delta=timedelta(minutes=35),
    timeout=600,
    allowed_states=['success', 'skipped'],
    mode='reschedule',
    retries=150,
    check_existence=True,
    dag=dag
)


check_dwd_sensor = ExternalTaskSensor(
    task_id='check_dwd_sensor',
    external_dag_id='DWH-KSA-ODS-DWD-SENSORS',
    external_task_id='end',
    execution_delta=timedelta(minutes=10),
    timeout=600,
    allowed_states=['success', 'skipped'],
    mode='reschedule',
    retries=150,
    check_existence=True,
    dag=dag
)

check_dwd_manual_no_settlement = ExternalTaskSensor(
    task_id='check_dwd_manual_no_settlement',
    external_dag_id='DWH-KSA-ODS-DWD-MANUAL-NO-SETTLEMENT',
    external_task_id='end',
    execution_delta=timedelta(minutes=35),
    timeout=600,
    allowed_states=['success', 'skipped'],
    mode='reschedule',
    retries=150,
    check_existence=True,
    dag=dag
)

mid = DummyOperator(
    task_id='mid',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

start >> check_dwd_no_settlement >> mid
start >> check_dwd_settlement >> mid
start >> check_dwd_manual_no_settlement >> mid
start >> check_dwd_hq_minutes >> mid
start >> check_dwd_sensor >> mid

db_dict = {
    'sahm_ods': {'priority': 10},
    'sahm_dwd': {'priority': 10}
}
for hive_db, conf in db_dict.items():
    priority = conf['priority']
    #  ds、next_ds只有在执行时才能获取到，此处方便引用
    data_date = "{{ ds }}"
    stat_task = BashOperator(
        task_id=f'data_cnt_stat_{hive_db}',
        dag=dag,
        #       ding=[Developer.Seven.value],
        execution_timeout=timedelta(seconds=3000),
        priority_weight=int(priority),
        bash_command=f" sh {template_dir}/spark/monitor/data_cnt_stat.sh {hive_db} {data_date} {curr_env} "
    )
    zero_task = BashOperator(
        task_id=f'zero_data_cnt_monitor_{hive_db}',
        dag=dag,
        #       ding=[Developer.Seven.value],
        execution_timeout=timedelta(seconds=3000),
        priority_weight=int(priority),
        bash_command=f" sh {template_dir}/spark/monitor/zero_data_cnt_monitor.sh {hive_db} {data_date} {curr_env} "
    )
    mid >> stat_task >> zero_task >> end

if __name__ == '__main__':
    dag.cli()
