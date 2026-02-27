from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from utils.phone_bot import call_up
import os
from airflow.operators.http_operator import SimpleHttpOperator

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")

# from datahub_provider.lineage.datahub import DatahubLineageBackend
import random

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 50,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
    'on_failure_callback': call_up,
    'params': {"phone_num": Developer.Louzhu.value},
}

dag = DAG(
    'DWH-KSA-ADS-CRM-APP-HISTORY-STOCK-T0',
    default_args=default_args,
    schedule_interval="35 23 * * *",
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

table01 = "ads_sa_app_history_stock_trade_order_di"
task01 = f"{table01}_t0"
check_table01 = TableCheckOperator(
    task_id='tableCheck_%s' % (task01),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_var_security_basic_info_di_t0", "dwd_sas_trd_stock_trade_order_df_t0"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
table01_task = BashOperator(
    task_id=task01,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table01}.sh" + " {{ next_ds }} " + curr_env
)

sync_task01 = BashOperator(
    task_id='SYNC-SR_%s' % (task01),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table01}.sh" + " {{ next_ds }} " + curr_env
)

# 刷新缓存
cache_ads_sa_app_history_stock_trade_order_di_11 = SimpleHttpOperator(
    task_id='cache_ads_sa_app_history_stock_trade_order_di_11',
    method='GET',  # 或 'GET' 根据你的需求
    http_conn_id='light_api',  # 需要在Airflow中配置相应的连接
    endpoint='lightApi/api/cache/11',  # 替换为实际的API端点
    retries=3,
    retry_delay=timedelta(minutes=5),
    dag=dag
)

cache_ads_sa_app_history_stock_trade_order_di_502 = SimpleHttpOperator(
    task_id='cache_ads_sa_app_history_stock_trade_order_di_502',
    method='GET',  # 或 'GET' 根据你的需求
    http_conn_id='light_api',  # 需要在Airflow中配置相应的连接
    endpoint='lightApi/api/cache/502',  # 替换为实际的API端点
    retries=3,
    retry_delay=timedelta(minutes=5),
    dag=dag
)

start >> check_table01 >> table01_task >> sync_task01 >> [cache_ads_sa_app_history_stock_trade_order_di_11,cache_ads_sa_app_history_stock_trade_order_di_502] >> end
if __name__ == '__main__':
    dag.cli()
