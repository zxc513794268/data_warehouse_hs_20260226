from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
# from datahub_provider.lineage.datahub import DatahubLineageBackend
import random
import os
from utils.callback import success_callback
from airflow.operators.checkmark import TableCheckOperator
from airflow.hooks.mysql_hook import MySqlHook
import os
from utils.trade_bit import checkSettleDayUST0
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator



# 需修改变量-start
os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")
dim_script_dir = Variable.get("dim_script")

# 需修改变量-end


default_args = {
    'owner': 'airflow',
    'depends_on_past': True,
    'start_date': datetime(2020, 1, 1),
    'retries': 5,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-DIM-DATA-T0-US',
    default_args=default_args,
    schedule_interval="35 09 * * *",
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


settle = DummyOperator(
    task_id='settle',
    dag=dag
)

skip = DummyOperator(
    task_id='skip',
    dag=dag
)



checkSettleDayUST0 = BranchPythonOperator(
    task_id='checkSettleDayUST0',
    dag=dag,
    provide_context=True,
    python_callable=checkSettleDayUST0
)


##########01-dim_sa_pub_stock_basic_inf_df.py-start##########
table01 = "dim_sa_pub_stock_basic_inf_df"
task01 = f"{table01}_t0_us"
check_table01 = TableCheckOperator(
    task_id='tableCheck_%s' % (task01),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sas_var_us_option_info_di_t0_us', 'ods_ksa_hq_security_definition_df_t0_us', 'ods_ksa_us_hq_security_definition_df_t0_us',
           'dwd_sas_var_security_basic_info_di_t0_us', 'dwd_sas_var_option_security_definition_df_t0_us', 'ods_ksa_hq_general_security_definition_df_t0_us','dwd_sas_var_sahm_us_fo_cstm_shs_df_t0_us','dwd_sas_var_saudi_market_data_df_t0_us'],
    retries=50,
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
    bash_command=f" sh {dim_script_dir}/{table01}.sh" + " {{ next_ds }} " + curr_env
)
settle >> check_table01 >> table01_task >> end
###########01-dim_sa_pub_stock_basic_inf_df.py-end###########

##########02-dim_sa_pub_market_channel_df.py-start##########
table02 = "dim_sa_pub_market_channel_df"
task02 = f"{table02}_t0_us"
check_table02 = TableCheckOperator(
    task_id='tableCheck_%s' % (task02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ods_ksa_channel_market_channel_df_t0_us", "ods_ksa_channel_market_channel_org_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
table02_task = BashOperator(
    task_id=task02,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table02}.sh" + " {{ next_ds }} " + curr_env
)
settle >> check_table02 >> table02_task >> end
###########02-dim_sa_pub_market_channel_df.py-end###########

##########03-dim_sa_pub_trade_date_df.py-start##########
table03 = "dim_sa_pub_trade_date_df"
task03 = f"{table03}_t0_us"
check_table03 = TableCheckOperator(
    task_id='tableCheck_%s' % (task03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ods_ksa_orionbroker_trading_calendar_date_df_t0_us","ods_ksa_orionbroker_trading_calendar_date_api_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
table03_task = BashOperator(
    task_id=task03,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table03}.sh" + " {{ next_ds }} " + curr_env
)
# sync_task03 = BashOperator(
#     task_id='SYNC-SR_%s' % (task03),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3600),
#     bash_command=f" sh {sr_script_dir}/table/{table03}.sh" + " {{ next_ds }} " + curr_env
# )
settle >> check_table03 >> table03_task  >> end
###########03-dim_sa_pub_trade_date_df.py-end###########

###########04-dim_sa_pub_settle_exchange_rate_df.py-start 20240621新增###########
table04 = "dim_sa_pub_settle_exchange_rate_df"
task04 = f"{table04}_t0_us"
check_table04 = TableCheckOperator(
    task_id=f'tableCheck_{task04}',
    conn_id='airflow_db',
    database_type='mysql',
    depends_on_past=True,
    table=['ods_ksa_settle_exchange_rate_df_t0_us'],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table04_task = BashOperator(
    task_id=task04,
    dag=dag,
    # ding=[Developer.louzhu.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table04}.sh" + " {{ next_ds }} " + curr_env
)


sync_table04 = BashOperator(
    task_id='SYNC-SR_%s' % (task04),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table04}.sh" + " {{ next_ds }} " + curr_env
)
settle >> check_table04 >> table04_task >> sync_table04 >> end
###########04-dim_sa_pub_settle_exchange_rate_df.py-end###########

start >> checkSettleDayUST0
checkSettleDayUST0 >> settle
checkSettleDayUST0 >> skip


if __name__ == '__main__':
    dag.cli()
