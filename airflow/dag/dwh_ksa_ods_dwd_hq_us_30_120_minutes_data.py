from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
import os
from utils.callback import success_callback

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
    'retries': 5,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    #    'timezone': 'Asia/Riyadh' , # 设置时区为沙特时区
}
dag = DAG(
    'DWH-KSA-ODS-DWD-HQ-US-30-120-MINUTES-DATA',
    default_args=default_args,
    schedule_interval="30 07 * * *",
    concurrency=16,
)


start = DummyOperator(
    task_id='start',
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

conf_check = {'ods_ksa_hq_history_us_hq_ptrade_minutes_30_data_0_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_30_data_1_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_30_data_2_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_30_data_3_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_30_data_4_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_30_data_5_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_30_data_6_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_30_data_7_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_120_data_0_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_120_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_120_data_1_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_120_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_120_data_2_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_120_data_di', 'weight': '10'},
              'ods_ksa_hq_history_us_hq_ptrade_minutes_120_data_3_di': {'table': 'dwd_sas_var_us_hq_ptrade_minutes_120_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_0_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_1_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_2_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_3_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_4_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_5_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_6_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_7_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_8_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_30_data_9_di': {'table': 'dwd_sas_var_us_hq_minutes_30_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_120_data_0_di': {'table': 'dwd_sas_var_us_hq_minutes_120_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_120_data_1_di': {'table': 'dwd_sas_var_us_hq_minutes_120_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_120_data_2_di': {'table': 'dwd_sas_var_us_hq_minutes_120_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_120_data_3_di': {'table': 'dwd_sas_var_us_hq_minutes_120_data_di', 'weight': '10'},
              'ods_ksa_us_hq_minutes_120_data_4_di': {'table': 'dwd_sas_var_us_hq_minutes_120_data_di', 'weight': '10'},
              }


second_tables=set()
for first_table in conf_check.keys():
    second_table = conf_check.get(first_table)['table']
    priority_weight = conf_check.get(first_table)['weight']

    first_task = BashOperator(
        task_id=first_table,
        dag=dag,
        priority_weight=int(priority_weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {sqoop_script_dir}/{first_table}.sh" + " {{ ds }} " + f" {curr_env} {sync_type}"
    )
    second_tables.add(second_table) # 如果first_task直接指向second_table，则first_task有一个完成second_table会立即执行
    start >> first_task >> mid

for second_table in second_tables:
    second_task = BashOperator(
        task_id=second_table,
        dag=dag,
        priority_weight=int(priority_weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {dwd_script_dir}/{second_table}.sh " + "{{ ds }} " + f" {curr_env} {sync_type}"
    )
    mid >> second_task >> end
if __name__ == "__main__":
    dag.cli()
