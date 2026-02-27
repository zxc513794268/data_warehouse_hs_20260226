from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from airflow.operators.datacheck import DataCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
import os
from utils.trade_bit import checkSettleDayUST0
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator
from airflow.exceptions import AirflowException
import random, time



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
    'DWH-KSA-ADS-REPORT-T0-US',
    default_args=default_args,
    schedule_interval="45 09 * * *",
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



def ManualRefresh(SR_DB, SR_TB, **kwargs):
    insert_sql = "REFRESH MATERIALIZED VIEW %s.%s" % (SR_DB, SR_TB)
    print(insert_sql)
    with MySqlHook(mysql_conn_id='starrocks_ro').get_cursor() as cursor:
        cursor.execute(insert_sql)
        result = cursor.fetchall()
    result = result[0][0] if result else ['FAILED']
    print("异步视图执行query_id:" + result)
    if result == 'FAILED':
        print("获取执行任务query_id失败")
        raise AirflowException("Refresh Materialized View Failed")
    else:
        for _ in range(10):
            query_sql = "select STATE from information_schema.task_runs where query_id='%s'" % (result)
            with MySqlHook(mysql_conn_id='starrocks_ro').get_cursor() as cursor:
                cursor.execute(query_sql)
                result2 = cursor.fetchall()
            state = result2[0][0] if result2 else ['FAILED']
            print("异步任务执行状态:" + state)
            if state == 'SUCCESS':
                print("refresh Successfully!")
                break
            elif state == 'FAILED':
                print("refresh Failed!")
                raise AirflowException("Refresh Materialized View Failed")
            else:
                print("异步任务执行中...")
                time.sleep(60)
                continue



#######################################################################################################################################
table16 = "ads_sa_bss_report_transaction_enquiry_di"
task16 = f"{table16}_t0_us"
check_task16 = TableCheckOperator(
    task_id='tableCheck_%s' % (task16),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_success_entrust_di_t0_us", "dwd_sas_trd_execution_report_di_t0_us"
        , "dws_sas_pty_user_info_df_t0_us", "dws_sas_pty_account_base_info_di_t0_us", "dwd_sas_trd_trade_view_for_app_di_t0_us"
        , "dim_sa_pub_stock_basic_inf_df_t0_us", "dim_sa_pub_trade_date_df_t0_us", "dwd_sas_trd_us_execution_report_di_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task16 = BashOperator(
    task_id=task16,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table16}.sh" + " {{ next_ds }} " + curr_env
)

sync_task16 = BashOperator(
    task_id='SYNC-SR_%s' % (task16),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table16}.sh" + " {{ next_ds }} " + curr_env
)

settle >> check_task16 >> spark_task16 >> sync_task16 >> end

# 20240621 新增以下5张表
######################################################################################################################################
table07 = "ads_sa_data_client_income_data_di"
task07 = f"{table07}_t0_us"
check_task07 = TableCheckOperator(
    task_id='tableCheck_%s' % (task07),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di_t0_us", "dws_sas_ast_client_penalty_inf_di_t0_us",
           "dws_sas_trd_client_fund_jour_di_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task07 = BashOperator(
    task_id=task07,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table07}.sh" + " {{ next_ds }} " + curr_env
)

sync_task07 = BashOperator(
    task_id='SYNC-SR_%s' % (task07),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table07}.sh" + " {{ next_ds }} " + curr_env
)

settle >> check_task07 >> spark_task07 >> sync_task07 >> end

######################################################################################################################################
table08 = "ads_sa_data_client_trade_detail_data_di"
task08 = f"{table08}_t0_us"
check_task08 = TableCheckOperator(
    task_id='tableCheck_%s' % (task08),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di_t0_us", "dim_sa_pub_stock_basic_inf_df_t0_us", "dws_sas_pty_user_info_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task08 = BashOperator(
    task_id=task08,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table08}.sh" + " {{ next_ds }} " + curr_env
)

sync_task08 = BashOperator(
    task_id='SYNC-SR_%s' % (task08),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table08}.sh" + " {{ next_ds }} " + curr_env
)

settle >> check_task08 >> spark_task08 >> sync_task08 >> end

######################################################################################################################################
table16 = "ads_sa_data_stock_trade_balance_rank_di"
task16 = f"{table16}_t0_us"
check_task16 = TableCheckOperator(
    task_id='tableCheck_%s' % (task16),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_trade_date_df_t0_us", "dws_sas_trd_client_trade_success_detail_di_t0_us",
           "dim_sa_pub_settle_exchange_rate_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task16 = BashOperator(
    task_id=task16,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table16}.sh" + " {{ next_ds }} " + curr_env
)

sync_task16 = BashOperator(
    task_id='SYNC-SR_%s' % (task16),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table16}.sh" + " {{ next_ds }} " + curr_env
)

settle >> check_task16 >> spark_task16 >> sync_task16 >> end

######################################################################################################################################
table19 = "ads_sa_data_stock_trade_balance_rank_wi"
task19 = f"{table19}_t0_us"
check_task19 = TableCheckOperator(
    task_id='tableCheck_%s' % (task19),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_trade_date_df_t0_us", "ads_sa_data_stock_trade_balance_rank_di_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task19 = BashOperator(
    task_id=task19,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table19}.sh" + " {{ next_ds }} " + curr_env
)

sync_task19 = BashOperator(
    task_id='SYNC-SR_%s' % (table19),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table19}.sh" + " {{ next_ds }} " + curr_env
)

settle >> check_task19 >> spark_task19 >> sync_task19 >> end

######################################################################################################################################

table24 = "mv_ads_member_security_success_entrust"
task24 = f"{table24}_t0_us"
check_table24 = TableCheckOperator(
    task_id='tableCheck_%s' % (task24),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_dim_sa_pub_settle_exchange_rate_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
table24_task = PythonOperator(
    task_id=task24,
    dag=dag,
    provide_context=True,
    python_callable=ManualRefresh,
    op_kwargs={'SR_DB': 'sahm_ads', 'SR_TB': table24},

)

settle >> check_table24 >> table24_task >> end


######################################################################################################################################
table26 = "ads_sa_data_client_income_data_member_di"
task26 = f"{table26}_t0_us"
check_task26 = TableCheckOperator(
    task_id='tableCheck_%s' % (task26),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di_t0_us", "dws_sas_ast_client_penalty_inf_di_t0_us",
           "dws_sas_trd_client_fund_jour_di_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task26 = BashOperator(
    task_id=task26,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table26}.sh" + " {{ next_ds }} " + curr_env
)

sync_task26 = BashOperator(
    task_id='SYNC-SR_%s' % (task26),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table26}.sh" + " {{ next_ds }} " + curr_env
)

settle >> check_task26 >> spark_task26 >> sync_task26 >> end
######################################################################################################################################
table27 = "ads_sa_data_client_channel_detail_huoke_di"
task27 = f"{table27}_t0_us"
check_task27 = TableCheckOperator(
    task_id='tableCheck_%s' % (task27),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pub_user_first_data_df_t0_us"
        ,"dws_sas_trd_client_success_entrust_di_t0_us", "dws_sas_pty_user_info_df_t0_us"
        , "dim_sa_pub_settle_exchange_rate_df_t0_us"
        ,"dwd_sas_chn_member_attribution_node_df_t0_us","dim_sa_pub_trade_date_df_t0_us"
        , "dim_sa_pub_market_channel_df_t0_us", "dws_sas_pty_account_base_info_di_t0_us"
        ,"dws_sas_trd_client_trade_success_detail_di_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task27 = BashOperator(
    task_id=task27,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table27}.sh" + " {{ ds }} " + curr_env
)

sync_task27 = BashOperator(
    task_id='SYNC-SR_%s' % (task27),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table27}.sh" + " {{ ds }} " + curr_env
)
settle >> check_task27 >> spark_task27 >> sync_task27 >> end
######################################################################################################################################
start >> checkSettleDayUST0
checkSettleDayUST0 >> settle
checkSettleDayUST0 >> skip

if __name__ == "__main__":
    dag.cli()
