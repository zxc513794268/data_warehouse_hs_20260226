from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from airflow.operators.datacheck import DataCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer, FeishuGroup
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
import os
from airflow.sensors.time_sensor import TimeSensor
from datetime import datetime, timedelta, time as time_
import pytz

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
    'DWH-KSA-ADS-HQ-TRADE',
    default_args=default_args,
    schedule_interval="20 00 * * *",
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
time_sensor_0750 = TimeSensor(
    task_id='time_sensor_0750',
    target_time=time_(hour=7, minute=50),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

table01 = "ads_bss_report_hq_day_volume_sa_di"

check_task01 = TableCheckOperator(
    task_id='tableCheck_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_var_hq_minutes_120_data_di"],
    retries=10,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task01 = BashOperator(
    task_id=table01,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table01}.sh" + " {{ ds }} " + curr_env
)

sync_task01 = BashOperator(
    task_id='SYNC-SR_%s' % (table01),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table01}.sh" + " {{ ds }} " + curr_env
)

start >> check_task01 >> spark_task01 >> sync_task01 >> end


#######################################################################################
table02 = "ads_bss_report_hq_day_volume_us_di"

check_task02 = TableCheckOperator(
    task_id='tableCheck_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_var_us_hq_minutes_120_data_di","dwd_sas_var_us_hq_ptrade_minutes_120_data_di"],
    retries=10,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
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

sync_task02 = BashOperator(
    task_id='SYNC-SR_%s' % (table02),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table02}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0750 >> check_task02 >> spark_task02 >> sync_task02 >> end

#######################################################################################
table03 = "ads_bss_report_hq_half_hour_volume_sa_di"

check_task03 = TableCheckOperator(
    task_id='tableCheck_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_var_hq_minutes_30_data_di"],
    retries=10,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task03 = BashOperator(
    task_id=table03,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table03}.sh" + " {{ ds }} " + curr_env
)

sync_task03 = BashOperator(
    task_id='SYNC-SR_%s' % (table03),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table03}.sh" + " {{ ds }} " + curr_env
)

start >>  check_task03 >> spark_task03 >> sync_task03 >> end

#######################################################################################
table04 = "ads_bss_report_hq_half_hour_volume_us_di"

check_task04 = TableCheckOperator(
    task_id='tableCheck_%s' % (table04),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_var_us_hq_minutes_30_data_di","dwd_sas_var_us_hq_ptrade_minutes_30_data_di"],
    retries=10,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task04 = BashOperator(
    task_id=table04,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table04}.sh" + " {{ ds }} " + curr_env
)

sync_task04 = BashOperator(
    task_id='SYNC-SR_%s' % (table04),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table04}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0750 >> check_task04 >> spark_task04 >> sync_task04 >> end

if __name__ == "__main__":
    dag.cli()
