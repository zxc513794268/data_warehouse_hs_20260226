from airflow import DAG
from datetime import datetime, timedelta, time
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from utils.callback import success_callback
import os
from functools import partial
from airflow.sensors.time_sensor import TimeSensor

# 需修改变量-start
sqoop_script_dir = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
ads_script_dir = Variable.get("ads_script")
os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
# 需修改变量-end


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 5,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
}
dag = DAG(
    'DWH-KSA-ODS-DWD-SENSORS',
    default_args=default_args,
    schedule_interval="30 00 * * *",
    concurrency=4,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

time_sensor_0600 = TimeSensor(
    task_id='time_sensor_0500',
    target_time=time(hour=6),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

# conf_no_check = {
#     'ods_ksa_oms_us_trade_order_di': {'table': 'dwd_sas_trd_us_trade_order_df', 'weight': 15}
#     , 'ods_ksa_oms_stock_trade_order_di': {'table': 'dwd_sas_trd_stock_trade_order_df', 'weight': 10}
#     , 'ods_ksa_es_ksa_data_analyzer': {'table': 'dwd_sas_trd_market_visit_log_di', 'weight': 10}
#     , 'ods_ksa_appsflyer_in_app_events_report_di': {'table': 'dwd_sa_appsflyer_in_app_events_report_di', 'weight': 10}
# }

sensors_all_data = BashOperator(
    task_id='ods_ksa_sensors_event_data_di',
    dag=dag,
    execution_timeout=timedelta(seconds=10800),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script_dir}/ods_ksa_sensors_event_data_di.sh" + " {{ ds }} " + f" {curr_env}"
)

# ======================================/搜索权重计算==================================================
ads_sa_app_search_stock_weight_di = BashOperator(
    task_id='ads_sa_app_search_stock_weight_di',
    dag=dag,
    execution_timeout=timedelta(seconds=7200),
    on_success_callback=success_callback,
    bash_command=f"sh {ads_script_dir}/ads_sa_app_search_stock_weight_di.sh" + " {{ ds }} " + f" {curr_env}"
)

ads_sa_app_search_stock_weight_di_sync = BashOperator(
    task_id='ads_sa_app_search_stock_weight_di_sync',
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {ads_script_dir}/ads_sa_app_search_stock_weight_di_sync.sh" + " {{ ds }} " + f" {curr_env}"
)
# ========================================================================================

# ======================================/神策启动事件AppStart数据==================================================
table01 = "dwd_sas_trd_sensors_event_data_di"
dwd_table01 = BashOperator(
    task_id=table01,
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{table01}.sh" + " {{ ds }} " + f" {curr_env}"
)
start >> sensors_all_data >> dwd_table01 >> end
start >> sensors_all_data >> time_sensor_0600 >> ads_sa_app_search_stock_weight_di >> ads_sa_app_search_stock_weight_di_sync >> end

# ========================================================================================
table02 = "dwd_sas_trd_sensors_event_all_column_di"
dwd_table02 = BashOperator(
    task_id=table02,
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{table02}.sh" + " {{ ds }} " + f" {curr_env}"
)
start >> sensors_all_data >> dwd_table02 >> end



# 解析某个event后，增加dwd调度
# eg： start >> ods_ksa_sensors_event_data_di >> dwd_sas_xxxxxxxxxx_di

if __name__ == "__main__":
    dag.cli()
