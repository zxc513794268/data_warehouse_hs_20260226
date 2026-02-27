from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from airflow.operators.checkmark import TableCheckOperator
from utils.developer import Developer
from utils.phone_bot import call_up
from utils.callback import success_callback
import os
from functools import partial

# 需修改变量-start
sqoop_script_dir = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
sync_type = Variable.get("sync_type")
os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")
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
    'DWH-KSA-ODS-DWD-MANUAL-NO-SETTLEMENT',
    default_args=default_args,
    schedule_interval="05 00 * * *",
    concurrency=10,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

check_country_table = TableCheckOperator(
    task_id='tableCheck_dwd_sas_pub_country_df',
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_pub_country_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table01 = 'ods_ksa_appsflyer_in_app_events_report_di'
table01_task = BashOperator(
    task_id=table01,
    dag=dag,
    retries=10,
    priority_weight=int(10),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script_dir}/{table01}.sh" + " {{ ds }} " + f" {curr_env} {sync_type}"
)
table_02 = 'dwd_sa_appsflyer_in_app_events_report_di'
table02_task = BashOperator(
    task_id=table_02,
    dag=dag,
    priority_weight=int(10),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{table_02}.sh " + "{{ ds }} " + f" {curr_env} {sync_type}"
)

table_03 = 'dwd_sa_appsflyer_protect360_di'
table03_task = BashOperator(
    task_id=table_03,
    dag=dag,
    priority_weight=int(10),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{table_03}.sh " + "{{ ds }} " + f" {curr_env} {sync_type}"
)

start >> table01_task >> check_country_table >> table02_task >> end
table01_task >> check_country_table >> table03_task >> end
# ========================================================================================
# 20250521 modified by theo.zeng 迁移该调度至dwh_ksa_ads_appsflyer.py
# table06 = "ads_sa_crm_ad_channel_member_data_di"
#
# table06_task = BashOperator(
#     task_id=table06,
#     dag=dag,
#     #       ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {ads_script_dir}/{table06}.sh" + " {{ ds }} " + curr_env
# )
#
# sync_task06 = BashOperator(
#     task_id='SYNC-SR_%s' % (table06),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3600),
#     bash_command=f" sh {sr_script_dir}/table/{table06}.sh" + " {{ ds }} " + curr_env
# )
#
# middlePoint >> table06_task >> sync_task06 >> end

if __name__ == "__main__":
    dag.cli()
