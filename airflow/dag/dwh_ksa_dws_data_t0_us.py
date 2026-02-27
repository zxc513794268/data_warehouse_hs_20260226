from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
import os
from utils.trade_bit import checkSettleDayUST0
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator


os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
dws_script_dir = Variable.get("dws_script")
sr_script_dir = Variable.get("sr_script")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 5,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-DWS-DATA-T0-US',
    default_args=default_args,
    schedule_interval="40 09 * * *",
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


table05 = "dws_sas_pty_user_info_df"
task05 = f"{table05}_t0_us"
table05_sr_01 = "ads_sa_data_client_attribution_channel_channel_df"
table05_sr_01_task = f"{table05_sr_01}_t0_us"
check_table05 = TableCheckOperator(
    task_id='tableCheck_%s' % (task05),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sa_pty_customer_ext_info_di_t0_us','dwd_sa_pty_customer_financial_profile_di_t0_us','dwd_sa_pty_customer_work_info_di_t0_us','dwd_sa_pub_dict_region_sa_df_t0_us','dwd_sas_acc_customer_fund_account_df_t0_us','dwd_sas_agt_account_apply_df_t0_us','dwd_sas_agt_member_money_deposit_df_t0_us','dwd_sas_chn_member_attribution_node_df_t0_us','dwd_sas_pty_account_owner_di_t0_us','dwd_sas_pty_account_owner_info_di_t0_us','dwd_sas_pty_adviser_account_owner_di_t0_us','dwd_sas_pty_adviser_di_t0_us','dwd_sas_pty_customer_address_info_df_t0_us','dwd_sas_pty_customer_base_info_df_t0_us','dwd_sas_pty_customer_identity_info_df_t0_us','dwd_sas_pty_customer_state_info_df_t0_us','dwd_sas_pty_member_df_t0_us','dim_sa_pub_market_channel_df_t0_us'],

    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table05_task = BashOperator(
    task_id=task05,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table05}.sh" + " {{ next_ds }} " + curr_env
)
# sync_task05 = BashOperator(
#     task_id='SYNC-SR_%s' % (table05_sr_01_task),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3600),
#     bash_command=f" sh {sr_script_dir}/table/{table05_sr_01}.sh" + " {{ next_ds }} " + curr_env
# )

settle >> check_table05 >> table05_task >> end

# ==============================================================================================\
table06 = "dws_sas_pty_account_base_info_di"
task06 = f"{table06}_t0_us"
check_table06 = TableCheckOperator(
    task_id='tableCheck_%s' % (task06),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_acc_base_money_account_di_t0_us", "dwd_sas_pty_customer_base_info_df_t0_us",
           "dws_sas_pty_user_info_df_t0_us", "dwd_sas_pty_account_owner_di_t0_us", "dwd_sas_pty_account_owner_info_di_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table06_task = BashOperator(
    task_id=task06,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table06}.sh" + " {{ next_ds }} " + curr_env
)
settle >> check_table06 >> table06_task >> end

# ==============================================================================================\


table19 = "dws_sas_trd_client_success_entrust_di"
task19 = f"{table19}_t0_us"
check_table19 = TableCheckOperator(
    task_id='tableCheck_%s' % (task19),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_acc_base_money_account_di_t0_us", "dwd_sas_pty_customer_base_info_df_t0_us",
           "dws_sas_pty_user_info_df_t0_us", "dwd_sas_pty_account_owner_di_t0_us"
        , "dwd_sas_pty_account_owner_info_di_t0_us","dim_sa_pub_stock_basic_inf_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table19_task = BashOperator(
    task_id=task19,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table19}.sh" + " {{ next_ds }} " + curr_env
)
settle >> check_table19 >> table19_task >> end

# ==============================================================================================

# 20240621 新增以下3张dws表
table03 = "dws_sas_ast_client_penalty_inf_di"
task03 = f"{table03}_t0_us"
check_table03 = TableCheckOperator(
    task_id='tableCheck_%s' % (task03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_customer_interest_log_di_t0_us", "dwd_sas_pty_member_df_t0_us", "dwd_sas_acc_customer_fund_account_df_t0_us",
           "dwd_sas_agt_extended_interest_rate_di_t0_us"],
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
    bash_command=f" sh {dws_script_dir}/{table03}.sh" + " {{ next_ds }} " + curr_env
)
settle >> check_table03 >> table03_task >> end

# ==============================================================================================\
table08 = "dws_sas_trd_client_fund_jour_di"
task08 = f"{table08}_t0_us"
check_table08 = TableCheckOperator(
    task_id='tableCheck_%s' % (task08),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sas_trd_money_account_balance_log_di_t0_us', 'dwd_sas_trd_trade_view_for_app_di_t0_us',
           'dwd_sas_ast_asset_money_balance_pat_di_t0_us',
           'dim_sa_pub_trade_date_df_t0_us', 'dim_sa_pub_stock_basic_inf_df_t0_us'],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table08_task = BashOperator(
    task_id=task08,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table08}.sh" + " {{ next_ds }} " + curr_env
)
settle >> check_table08 >> table08_task >> end


# =============================================t0_us不依赖dws_sas_trd_client_asset_jour_inf_di、dwd_sas_trd_member_oper_log_di=================================================\
table15 = "dws_sas_pub_user_first_data_df"
task15 = f"{table15}_t0_us"
check_table15 = TableCheckOperator(
    task_id='tableCheck_%s' % (task15),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_user_info_df_t0_us", "dwd_sas_pty_customer_base_info_df_t0_us", "dwd_sas_pty_member_df_t0_us"
        ,"dwd_sas_trd_trade_view_for_app_di_t0_us"
        , "dwd_sas_pty_customer_state_info_df_t0_us", "dim_sa_pub_settle_exchange_rate_df_t0_us"
        ,"dwd_sas_trd_all_security_success_entrust_di_t0_us"
        ,"dwd_sas_trd_us_security_success_entrust_di_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table15_task = BashOperator(
    task_id=task15,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table15}.sh" + " {{ next_ds }} " + curr_env
)
sync_task15 = BashOperator(
    task_id='SYNC-SR_%s' % (task15),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table15}.sh" + " {{ next_ds }} " + curr_env
)

settle >> check_table15 >> table15_task >> sync_task15 >> end

# ==============================================================================================\
table17 = "dws_sas_trd_client_trade_success_detail_di"
task17 = f"{table17}_t0_us"
check_table17 = TableCheckOperator(
    task_id='tableCheck_%s' % (task17),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_trade_view_for_app_di_t0_us", "dwd_sas_trd_us_security_success_entrust_di_t0_us",
           "dwd_sas_trd_all_security_success_entrust_di_t0_us", "dwd_sas_acc_asset_account_df_t0_us", "dim_sa_pub_trade_date_df_t0_us",
           "dim_sa_pub_stock_basic_inf_df_t0_us", "dwd_sas_acc_customer_fund_account_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table17_task = BashOperator(
    task_id=task17,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table17}.sh" + " {{ next_ds }} " + curr_env
)
settle >> check_table17 >> table17_task >> end


start >> checkSettleDayUST0
checkSettleDayUST0 >> settle
checkSettleDayUST0 >> skip


if __name__ == "__main__":
    dag.cli()
