from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from airflow.operators.python_operator import PythonOperator
import os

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
    'DWH-KSA-DWS-DATA-T0',
    default_args=default_args,
    schedule_interval="30 18 * * *",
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

table05 = "dws_sas_pty_user_info_df"
task05= f"{table05}_t0"
table05_sr_01 = "ads_sa_data_client_attribution_channel_channel_df"
table05_sr_01_task = f"{table05_sr_01}_t0"
check_table05 = TableCheckOperator(
    task_id='tableCheck_%s' % (task05),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sa_pty_customer_ext_info_di_t0','dwd_sa_pty_customer_financial_profile_di_t0','dwd_sa_pty_customer_work_info_di_t0','dwd_sa_pub_dict_region_sa_df_t0','dwd_sas_acc_customer_fund_account_df_t0','dwd_sas_agt_account_apply_df_t0','dwd_sas_agt_member_money_deposit_df_t0','dwd_sas_chn_member_attribution_node_df_t0','dwd_sas_pty_account_owner_di_t0','dwd_sas_pty_account_owner_info_di_t0','dwd_sas_pty_adviser_account_owner_di_t0','dwd_sas_pty_adviser_di_t0','dwd_sas_pty_customer_address_info_df_t0','dwd_sas_pty_customer_base_info_df_t0','dwd_sas_pty_customer_identity_info_df_t0','dwd_sas_pty_customer_state_info_df_t0','dwd_sas_pty_member_df_t0','dim_sa_pub_market_channel_df_t0'],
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
sync_task05 = BashOperator(
    task_id='SYNC-SR_%s' % (table05_sr_01_task),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table05_sr_01}.sh" + " {{ next_ds }} " + curr_env
)

start >> check_table05 >> table05_task >> sync_task05 >> end



# ==============================================================================================\
table06 = "dws_sas_pty_account_base_info_di"
task06= f"{table06}_t0"
check_table06 = TableCheckOperator(
    task_id='tableCheck_%s' % (task06),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_acc_base_money_account_di_t0", "dwd_sas_pty_customer_base_info_df_t0",
           "dws_sas_pty_user_info_df_t0", "dwd_sas_pty_account_owner_di_t0", "dwd_sas_pty_account_owner_info_di_t0"],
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
start >> check_table06 >> table06_task >> end

# ==============================================================================================\
table17 = "dws_sas_trd_client_trade_success_detail_di"
task17= f"{table17}_t0"
check_table17 = TableCheckOperator(
    task_id='tableCheck_%s' % (task17),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_trade_view_for_app_di_t0", "dwd_sas_trd_us_security_success_entrust_di_t0"
        , "dwd_sas_trd_all_security_success_entrust_di_t0", "dwd_sas_acc_asset_account_df_t0", "dim_sa_pub_trade_date_df_t0"
        , "dim_sa_pub_stock_basic_inf_df_t0", "dwd_sas_acc_customer_fund_account_df_t0"],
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
start >> check_table17 >> table17_task >> end


# ==============================================================================================\
table16 = "dws_sas_trd_settlement_trade_detail_di"
task16= f"{table16}_t0"
check_table16 = TableCheckOperator(
    task_id='tableCheck_%s' % (task16),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_settlement_detail_record_pat_di_t0","dwd_sas_acc_asset_account_df_t0", "dim_sa_pub_trade_date_df_t0"
        , "dim_sa_pub_stock_basic_inf_df_t0", "dwd_sas_acc_customer_fund_account_df_t0"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table16_task = BashOperator(
    task_id=task16,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table16}.sh" + " {{ next_ds }} " + curr_env
)
start >> check_table16 >> table16_task >> end

# ==============================================================================================\
table17 = "dws_sas_trd_client_success_entrust_di"
task17= f"{table17}_t0"
check_table17 = TableCheckOperator(
    task_id='tableCheck_%s' % (task17),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_all_security_success_entrust_di_t0","dwd_sas_trd_us_security_success_entrust_di_t0"
        , "dws_sas_pty_user_info_df_t0"
        , "dim_sa_pub_trade_date_df_t0", "dim_sa_pub_stock_basic_inf_df_t0"],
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
start >> check_table17 >> table17_task >> end


if __name__ == "__main__":
    dag.cli()
