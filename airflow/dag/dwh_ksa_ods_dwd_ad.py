from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from utils.callback import success_callback
import os


from airflow.operators.checkmark import TableCheckOperator

# 需修改变量-start
dag_name = 'DWH-KSA-ODS-DWD-AD'
sqoop_script = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
sync_type = Variable.get("sync_type")
os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
google_refresh_token = Variable.get("google_refresh_token")
sr_script_dir = Variable.get("sr_script")
# 需修改变量-end
default_args = {
    'owner': 'airflow',
    'depends_on_past': True,
    'start_date': datetime(2020, 1, 1),
    'retries': 3,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}
dag = DAG(
    dag_name,
    default_args=default_args,
    schedule_interval="30 06 * * *",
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

ods_table_01 = 'ods_sa_ad_report_daily_di'

priority_weight_01 = 10
ods_task_01 = BashOperator(
    task_id=ods_table_01,
    dag=dag,
    priority_weight=int(priority_weight_01),
    execution_timeout=timedelta(seconds=5400),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script}/{ods_table_01}.sh" + " {{ ds }} " + f" {curr_env}"
)

ods_table_02 = 'ods_sa_ad_report_daily_apple_di'
priority_weight_02 = 10
ods_task_02 = BashOperator(
    task_id=ods_table_02,
    dag=dag,
    priority_weight=int(priority_weight_02),
    execution_timeout=timedelta(seconds=5400),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script}/{ods_table_02}.sh" + " {{ ds }} " + f" {curr_env}"
)

dwd_table = 'dwd_sa_ad_report_daily_di'
priority_weight_dwd = 10
dwd_task = BashOperator(
    task_id=dwd_table,
    dag=dag,
    priority_weight=int(priority_weight_dwd),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{dwd_table}.sh " + "{{ ds }}" + f" {curr_env} ")

ods_table_tiktok = 'ods_sa_ad_report_daily_tiktok_di'
priority_weight_tiktok = 10
ods_task_tiktok = BashOperator(
    task_id=ods_table_tiktok,
    dag=dag,
    priority_weight=int(priority_weight_tiktok),
    execution_timeout=timedelta(seconds=5400),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script}/{ods_table_tiktok}.sh" + " {{ ds }} " + f" {curr_env}"
)

dwd_table_tiktok = 'dwd_sa_ad_report_daily_tiktok_di'
priority_weight_dwd = 10
dwd_task_tiktok = BashOperator(
    task_id=dwd_table_tiktok,
    dag=dag,
    priority_weight=int(priority_weight_dwd),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{dwd_table_tiktok}.sh " + "{{ ds }}" + f" {curr_env} ")

start >> [ods_task_01,ods_task_02,check_country_table] >> dwd_task >> end

start >> [ods_task_tiktok,check_country_table] >> dwd_task_tiktok >> end

ods_table_snapchat = 'ods_sa_ad_report_daily_snapchat_di'
priority_weight_ods_snapchat = 10
ods_task_snapchat = BashOperator(
    task_id=ods_table_snapchat,
    dag=dag,
    priority_weight=int(priority_weight_ods_snapchat),
    execution_timeout=timedelta(seconds=5400),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script}/{ods_table_snapchat}.sh" + " {{ ds }} " + f" {curr_env}"
)

dwd_table_snapchat = 'dwd_sa_ad_report_daily_snapchat_di'
priority_weight_snapchat_dwd = 10
dwd_task_snapchat = BashOperator(
    task_id=dwd_table_snapchat,
    dag=dag,
    priority_weight=int(priority_weight_snapchat_dwd),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{dwd_table_snapchat}.sh " + "{{ ds }}" + f" {curr_env} "
)

start >> [ods_task_snapchat,check_country_table] >> dwd_task_snapchat >> end

ods_table_moloco = 'ods_sa_ad_report_daily_moloco_di'
priority_weight_ods_moloco = 10
ods_task_moloco = BashOperator(
    task_id=ods_table_moloco,
    dag=dag,
    priority_weight=int(priority_weight_ods_moloco),
    execution_timeout=timedelta(seconds=5400),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script}/{ods_table_moloco}.sh" + " {{ ds }} " + f" {curr_env}"
)

dwd_table_moloco = 'dwd_sa_ad_report_daily_moloco_di'
priority_weight_moloco_dwd = 10
dwd_task_moloco = BashOperator(
    task_id=dwd_table_moloco,
    dag=dag,
    priority_weight=int(priority_weight_moloco_dwd),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{dwd_table_moloco}.sh " + "{{ ds }}" + f" {curr_env} "
)

start >> [ods_task_moloco,check_country_table] >> dwd_task_moloco >> end

ods_table_facebook = 'ods_sa_ad_report_daily_facebook_di'
priority_weight_ods_facebook = 10
ods_task_facebook = BashOperator(
    task_id=ods_table_facebook,
    dag=dag,
    priority_weight=int(priority_weight_ods_facebook),
    execution_timeout=timedelta(seconds=5400),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script}/{ods_table_facebook}.sh" + " {{ ds }} " + f" {curr_env}"
)

dwd_table_facebook = 'dwd_sa_ad_report_daily_facebook_di'
priority_weight_facebook_dwd = 10
dwd_task_facebook = BashOperator(
    task_id=dwd_table_facebook,
    dag=dag,
    priority_weight=int(priority_weight_facebook_dwd),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{dwd_table_facebook}.sh " + "{{ ds }}" + f" {curr_env} "
)

start >> [ods_task_facebook,check_country_table] >> dwd_task_facebook >> end

if __name__ == "__main__":
    dag.cli()
