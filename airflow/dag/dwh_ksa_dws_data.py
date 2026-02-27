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
    'DWH-KSA-DWS-DATA',
    default_args=default_args,
    schedule_interval="30 00 * * *",
    concurrency=8,
)

# # def some_task_in_dws(**context):
# #     message_from_dag_DWH_KSA_ODS_DWD_SETTLEMENT = context.get('dag_run').conf.get('message')
# #     print(f"Message from DWH-KSA-ODS-DWD-SETTLEMENT: {message_from_dag_DWH_KSA_ODS_DWD_SETTLEMENT}")
# def some_task_in_dws(**kwargs):
#     # Task logic for DAG A
#     # Accessing context information
#     execute_date = kwargs.get('ds')
#     ti = kwargs['ti']
#     result = ti.xcom_pull(dag_id='DWH-KSA-ODS-DWD-SETTLEMENT',task_ids='trigger_dws',key='return_value')
#     print("execute_date from result is "+f'{result}'+",Task succeeded!")
#     if result == execute_date:
#         print("Task succeeded!")
#         return "success"
#     else:
#         print("Task is up for retry...")
#         return "up_for_retry"
#
# python_task = PythonOperator(
#     task_id='some_task_in_dws',
#     python_callable=some_task_in_dws,
#     provide_context=True,
#     dag=dag
# )


start = DummyOperator(
    task_id='start',
    dag=dag
)
end = DummyOperator(
    task_id='end',
    dag=dag
)

table01 = "dws_sas_var_stock_price_inf_di"

check_table01 = TableCheckOperator(
    task_id='tableCheck_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_var_sa_hq_day_data_di", "dwd_sas_var_us_hq_day_data_di", "dwd_sas_var_us_option_hq_day_data_di",
           "dwd_sas_var_us_otc_hq_day_data_di",
           "dim_sa_pub_stock_basic_inf_df", "dwd_sas_trd_trade_view_for_app_di", "dim_sa_pub_trade_date_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table01_task = BashOperator(
    task_id=table01,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=4200),
    priority_weight=int(20),
    bash_command=f" sh {dws_script_dir}/{table01}.sh" + " {{ ds }} " + curr_env
)
start >> check_table01 >> table01_task >> end

table02 = "dws_sas_ast_client_fund_inf_di"
check_table02 = TableCheckOperator(
    task_id='tableCheck_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_trade_date_df", "dim_sa_pub_settle_exchange_rate_df", "dwd_sas_acc_base_money_account_di",
           "dwd_sas_ast_asset_money_balance_pat_di", "dws_sas_ast_client_stock_inf_di", "dwd_sas_pty_account_owner_di",
           "dwd_sas_agt_margin_contract_di", "dwd_sas_agt_record_date_change_log_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table02_task = BashOperator(
    task_id=table02,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table02}.sh" + " {{ ds }} " + curr_env
)

sync_task02 = BashOperator(
    task_id='SYNC-SR_%s' % (table02),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table02}.sh" + " {{ ds }} " + curr_env
)

start >> check_table02 >> table02_task >>sync_task02>> end

# =========================================================================================

table03 = "dws_sas_ast_client_penalty_inf_di"
check_table03 = TableCheckOperator(
    task_id='tableCheck_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_customer_interest_log_di", "dwd_sas_pty_member_df", "dwd_sas_acc_customer_fund_account_df",
           "dwd_sas_agt_extended_interest_rate_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table03_task = BashOperator(
    task_id=table03,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table03}.sh" + " {{ ds }} " + curr_env
)
start >> check_table03 >> table03_task >> end

# =====================================================================================
table04 = "dws_sas_ast_client_stock_inf_di"
check_table04 = TableCheckOperator(
    task_id='tableCheck_%s' % (table04),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dim_sa_pub_trade_date_df', 'dwd_sas_ast_us_security_holding_pat_di',
           'dwd_sas_ast_us_security_holding_pat_new_di',
           'dwd_sas_ast_security_holding_pat_di', 'dim_sa_pub_stock_basic_inf_df', 'dws_sas_var_stock_price_inf_di',
           'dwd_sas_agt_settle_margin_ratio_di', 'dwd_sas_acc_customer_fund_account_df',
           'dwd_sas_trd_trade_view_for_app_di', 'dwd_sas_agt_risk_security_calc_backup_di'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table04_task = BashOperator(
    task_id=table04,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table04}.sh" + " {{ ds }} " + curr_env
)
sync_task04 = BashOperator(
    task_id='SYNC-SR_%s' % (table04),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table04}.sh" + " {{ ds }} " + curr_env
)
start >> check_table04 >> table04_task >>sync_task04 >> end

# ===========================================================================================


table05 = "dws_sas_pty_user_info_df"
table05_sr_01 = "ads_sa_data_client_attribution_channel_channel_df"
check_table05 = TableCheckOperator(
    task_id='tableCheck_%s' % (table05),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sa_pty_customer_ext_info_di', 'dwd_sa_pty_customer_financial_profile_di',
           'dwd_sa_pty_customer_work_info_di', 'dwd_sa_pub_dict_region_sa_df', 'dwd_sas_acc_customer_fund_account_df',
           'dwd_sas_agt_account_apply_df', 'dwd_sas_agt_member_money_deposit_df',
           'dwd_sas_chn_member_attribution_node_df', 'dwd_sas_pty_account_owner_di',
           'dwd_sas_pty_account_owner_info_di', 'dwd_sas_pty_adviser_account_owner_di', 'dwd_sas_pty_adviser_di',
           'dwd_sas_pty_customer_address_info_df', 'dwd_sas_pty_customer_base_info_df',
           'dwd_sas_pty_customer_identity_info_df', 'dwd_sas_pty_customer_state_info_df', 'dwd_sas_pty_member_df',
           'dim_sa_pub_market_channel_df'],

    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table05_task = BashOperator(
    task_id=table05,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table05}.sh" + " {{ ds }} " + curr_env
)
sync_task05 = BashOperator(
    task_id='SYNC-SR_%s' % (table05_sr_01),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table05_sr_01}.sh" + " {{ ds }} " + curr_env
)

start >> check_table05 >> table05_task >> sync_task05 >> end

# ==============================================================================================\
table06 = "dws_sas_pty_account_base_info_di"
check_table06 = TableCheckOperator(
    task_id='tableCheck_%s' % (table06),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_acc_base_money_account_di", "dwd_sas_pty_customer_base_info_df",
           "dws_sas_pty_user_info_df", "dwd_sas_pty_account_owner_di", "dwd_sas_pty_account_owner_info_di",
           "dwd_sas_acc_asset_account_df", "dwd_sas_agt_margin_contract_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table06_task = BashOperator(
    task_id=table06,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table06}.sh" + " {{ ds }} " + curr_env
)
start >> check_table06 >> table06_task >> end

# ==============================================================================================\
table07 = "dws_sas_trd_client_equity_action_di"
check_table07 = TableCheckOperator(
    task_id='tableCheck_%s' % (table07),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_customer_equity_di", "dwd_sas_agt_equity_action_plan_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table07_task = BashOperator(
    task_id=table07,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table07}.sh" + " {{ ds }} " + curr_env
)
start >> check_table07 >> table07_task >> end

# ==============================================================================================\
table08 = "dws_sas_trd_client_fund_jour_di"
check_table08 = TableCheckOperator(
    task_id='tableCheck_%s' % (table08),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sas_trd_money_account_balance_log_di', 'dwd_sas_trd_trade_view_for_app_di',
           'dwd_sas_ast_asset_money_balance_pat_di',
           'dim_sa_pub_trade_date_df', 'dim_sa_pub_stock_basic_inf_df'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table08_task = BashOperator(
    task_id=table08,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table08}.sh" + " {{ ds }} " + curr_env
)
start >> check_table08 >> table08_task >> end

# ==============================================================================================\
table09 = "dws_sas_trd_client_stock_jour_di"
check_table09 = TableCheckOperator(
    task_id='tableCheck_%s' % (table09),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sas_ast_stock_holding_log_di', 'dwd_sas_ast_us_holding_log_di', 'dwd_sas_trd_trade_view_for_app_di',
           'dwd_sas_pub_report_include_biz_code_df', 'dim_sa_pub_stock_basic_inf_df', 'dim_sa_pub_trade_date_df'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table09_task = BashOperator(
    task_id=table09,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table09}.sh" + " {{ ds }} " + curr_env
)
start >> check_table09 >> table09_task >> end

# ==============================================================================================\
table11 = "dws_sas_ast_client_asset_inf_di"
check_table11 = TableCheckOperator(
    task_id='tableCheck_%s' % (table11),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dws_sas_ast_client_stock_inf_di', 'dws_sas_ast_client_fund_inf_di', 'dws_sas_trd_client_asset_jour_inf_di',
           'dim_sa_pub_trade_date_df',
           'dim_sa_pub_settle_exchange_rate_df', 'dwd_sas_acc_customer_fund_account_df'],
    retries=40,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table11_task = BashOperator(
    task_id=table11,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table11}.sh" + " {{ ds }} " + curr_env
)

sync_task11 = BashOperator(
    task_id='SYNC-SR_%s' % (table11),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table11}.sh" + " {{ ds }} " + curr_env
)
start >> check_table11 >> table11_task >> sync_task11 >> end

# ==============================================================================================\
table12 = "dws_sas_trd_branch_holding_detail_pat_jour_di"
check_table12 = TableCheckOperator(
    task_id='tableCheck_%s' % (table12),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_us_branch_holding_detail_pat_di", "dwd_sas_ast_all_branch_holding_detail_pat_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table12_task = BashOperator(
    task_id=table12,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table12}.sh" + " {{ ds }} " + curr_env
)
start >> check_table12 >> table12_task >> end
# #==============================================================================================\
# table13="dws_sas_trd_adviser_bonus_amount_di"
# check_table13 = TableCheckOperator(
#         task_id='tableCheck_%s' % (table13),
#         conn_id='airflow_db',
#         database_type='mysql',
#         table=["ods_mal_settle_trade_view_for_app_di", "ods_mal_orionbroker_adviser_account_owner_df","ods_mal_orionbroker_adviser_df","ods_mal_orionbroker_asset_account_adviser_bonus_df","ods_mal_orionbroker_adviser_bonus_df","ods_mal_orionbroker_bonus_entrust_way_df","ods_mal_orionbroker_bonus_period_detail_df"],
#         retries=20,
#         retry_delay=timedelta(minutes=3),
#      #   ding=[Developer.Wind.value],
#         ding_on_retry=False,
#         ding_on_failure=True,
#         dag=dag
# )
#
# table13_task=BashOperator(
#         task_id=table13,
#         dag=dag,
#  #       ding=[Developer.Seven.value],
#         execution_timeout=timedelta(seconds=3000),
#         priority_weight=int(10),
# bash_command=f" sh {dws_script_dir}/{table13}.sh" + " {{ ds }} " + curr_env
# )
#
# sync_task13 = BashOperator(
#         task_id='SYNC-SR_%s' % (table13),
#         dag=dag,
# #         ding=[Developer.Seven.value],
#         execution_timeout=timedelta(seconds=3600),
# bash_command=f" sh {sr_script_dir}/table/{table13}.sh" + " {{ ds }} " + curr_env
#     )
#
# start  >> check_table13 >> table13_task >>  sync_task13 >> end

# ==============================================================================================\
table14 = "dws_sas_trd_client_asset_jour_inf_di"
check_table14 = TableCheckOperator(
    task_id='tableCheck_%s' % (table14),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_pty_member_df", "dwd_sas_acc_customer_fund_account_df"
        , "dwd_sas_agt_member_money_deposit_df", "dwd_sas_agt_member_money_withdraw_df",
           "dwd_sas_agt_member_stock_deposit_df"
        , "dwd_sas_agt_member_stock_deposit_item_df", "dwd_sas_agt_member_stock_withdraw_df",
           "dwd_sas_agt_member_stock_withdraw_item_df", "dwd_sas_ast_stock_holding_log_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table14_task = BashOperator(
    task_id=table14,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table14}.sh" + " {{ ds }} " + curr_env
)

sync_task14 = BashOperator(
    task_id='SYNC-SR_%s' % (table14),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table14}.sh" + " {{ ds }} " + curr_env
)

start >> check_table14 >> table14_task >> sync_task14 >> end

# ==========================================//临时注释dwd_sas_trd_trade_view_for_app_di依赖====================================================\
table15 = "dws_sas_pub_user_first_data_df"
check_table15 = TableCheckOperator(
    task_id='tableCheck_%s' % (table15),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_user_info_df", "dwd_sas_pty_customer_base_info_df", "dwd_sas_pty_member_df",
           "dwd_sas_trd_member_oper_log_di"
                           ,"dwd_sas_trd_trade_view_for_app_di"
        , "dwd_sas_pty_customer_state_info_df", "dim_sa_pub_settle_exchange_rate_df"
        , "dws_sas_trd_client_asset_jour_inf_di","dwd_sas_trd_all_security_success_entrust_di"
        ,"dwd_sas_trd_us_security_success_entrust_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table15_task = BashOperator(
    task_id=table15,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=4500),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table15}.sh" + " {{ ds }} " + curr_env
)

sync_task15 = BashOperator(
    task_id='SYNC-SR_%s' % (table15),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table15}.sh" + " {{ ds }} " + curr_env
)

start >> check_table15 >> table15_task >> sync_task15 >> end

# ==============================================================================================\
table16 = "dws_sas_trd_settlement_trade_detail_di"

check_table16 = TableCheckOperator(
    task_id='tableCheck_%s' % (table16),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_settlement_detail_record_pat_di", "dwd_sas_acc_asset_account_df", "dim_sa_pub_trade_date_df"
        , "dim_sa_pub_stock_basic_inf_df", "dwd_sas_acc_customer_fund_account_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table16_task = BashOperator(
    task_id=table16,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table16}.sh" + " {{ ds }} " + curr_env
)
start >> check_table16 >> table16_task >> end
# ==============================================================================================\
table17 = "dws_sas_trd_client_trade_success_detail_di"

check_table17 = TableCheckOperator(
    task_id='tableCheck_%s' % (table17),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_trade_view_for_app_di", "dwd_sas_trd_us_security_success_entrust_di"
        , "dwd_sas_trd_all_security_success_entrust_di", "dwd_sas_acc_asset_account_df", "dim_sa_pub_trade_date_df"
        , "dim_sa_pub_stock_basic_inf_df", "dwd_sas_acc_customer_fund_account_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table17_task = BashOperator(
    task_id=table17,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table17}.sh" + " {{ ds }} " + curr_env
)
start >> check_table17 >> table17_task >> end
# ==============================================================================================\
table18 = "dws_sas_trd_client_branch_stockjour_di"

check_table18 = TableCheckOperator(
    task_id='tableCheck_%s' % (table18),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_branch_detail_holding_log_di", "dwd_sas_ast_us_branch_detail_holding_log_di"
        , "dwd_sas_pub_report_include_biz_code_df", "dim_sa_pub_stock_basic_inf_df", "dim_sa_pub_trade_date_df"
           ],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table18_task = BashOperator(
    task_id=table18,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table18}.sh" + " {{ ds }} " + curr_env
)
start >> check_table18 >> table18_task >> end
# ==============================================================================================\


table19 = "dws_sas_trd_client_success_entrust_di"

check_table19 = TableCheckOperator(
    task_id='tableCheck_%s' % (table19),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_all_security_success_entrust_di", "dim_sa_pub_trade_date_df"
        , "dwd_sas_trd_us_security_success_entrust_di", "dws_sas_pty_user_info_df"
        , "dim_sa_pub_stock_basic_inf_df"
           ],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table19_task = BashOperator(
    task_id=table19,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table19}.sh" + " {{ ds }} " + curr_env
)
start >> check_table19 >> table19_task >> end
# ==============================================================================================\
table20 = "dws_sas_trd_member_login_log_di"

check_table20 = TableCheckOperator(
    task_id='tableCheck_%s' % (table20),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_asset_jour_inf_di", "dwd_sas_trd_member_oper_log_di", "dwd_sas_pty_customer_base_info_df"
        , "dwd_sas_pty_member_df", "dwd_sas_agt_account_apply_df"
        , "dwd_sas_agt_member_money_deposit_df", "dwd_sas_acc_customer_fund_account_df", "dim_sa_pub_market_channel_df"
        , "dwd_sas_trd_all_security_success_entrust_di", "dwd_sas_trd_us_security_success_entrust_di"
           ],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table20_task = BashOperator(
    task_id=table20,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table20}.sh" + " {{ ds }} " + curr_env
)
start >> check_table20 >> table20_task >> end
# ==============================================================================================\
table22 = "dws_sas_ast_client_margin_contract_fee_di"

check_table22 = TableCheckOperator(
    task_id='tableCheck_%s' % (table22),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sas_agt_margin_contract_di', 'dwd_sas_agt_margin_contract_fee_log_di',
           'dwd_sas_acc_customer_fund_account_df',
           'dwd_sas_trd_money_account_balance_log_di', 'dwd_sas_trd_stock_trade_order_df',
           'dwd_sas_agt_auto_trade_task_relation_di'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table22_task = BashOperator(
    task_id=table22,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table22}.sh" + " {{ ds }} " + curr_env
)
start >> check_table22 >> table22_task >> end
# ==============================================================================================\
table23 = "dws_sas_trd_member_optional_stock_di"

check_table23 = TableCheckOperator(
    task_id='tableCheck_%s' % (table23),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_member_optional_stock_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table23_task = BashOperator(
    task_id=table23,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table23}.sh" + " {{ ds }} " + curr_env
)
start >> check_table23 >> table23_task >> end
# ==============================================================================================\

"""
table10="dws_as_client_money_jour_di"
check_table12 = TableCheckOperator(
        task_id='tableCheck_%s' % (table12),
        conn_id='airflow_db',
        database_type='mysql',
        table=["dws_sas_ast_client_stock_inf_di", "dws_sas_ast_client_fund_inf_di", "dwd_sas_acc_base_money_account_df","dwd_sgp_ast_asset_money_balance_pat_di"],
        retries=20,
        retry_delay=timedelta(minutes=3),
     #   ding=[Developer.Seven.value],
        ding_on_retry=False,
        ding_on_failure=True,
        dag=dag
)

table12_task=BashOperator(
        task_id=table12,
        dag=dag,
 #       ding=[Developer.Seven.value],
        execution_timeout=timedelta(seconds=3000),
        priority_weight=int(10),
bash_command=f" sh {dws_script_dir}/{table12}.sh" + " {{ ds }} " + curr_env
)
start >> check_table12 >> table12_task >> end
"""

# ==============================================================================================
table25 = "dws_sas_pty_account_apply_info_df"

check_table25 = TableCheckOperator(
    task_id='tableCheck_%s' % (table25),
    conn_id='airflow_db',
    database_type='mysql',
    table=[
            "dwd_sas_agt_account_apply_df","dwd_sas_acc_customer_fund_account_df","dwd_sa_pty_account_apply_iam_data_di",
           "dwd_sa_pty_customer_ext_info_di","dwd_sa_pty_customer_work_info_di","dwd_sa_pty_customer_financial_profile_di",
           "dwd_sa_pty_customer_investment_profile_di"
           ],
    retries=20,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table25_task = BashOperator(
    task_id=table25,
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table25}.sh" + " {{ ds }} " + curr_env
)
start >> check_table25 >> table25_task >> end
# ==============================================================================================
table26 = "dws_sas_ast_trade_cost_detail_di"

check_table26 = TableCheckOperator(
    task_id='tableCheck_%s' % (table26),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_ast_holding_cost_log_di","dwd_sas_trd_all_security_success_entrust_di","dwd_sas_trd_us_security_success_entrust_di"
    ,"dwd_sas_acc_base_money_account_di","dwd_sas_trd_trade_view_for_app_di"
    ,"dwd_sas_trd_stock_trade_order_df","dwd_sas_trd_us_trade_order_df"
    ,"dws_sas_pty_user_info_df","dim_sa_pub_trade_date_df"
           ],
    retries=20,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table26_task = BashOperator(
    task_id=table26,
    dag=dag,
    execution_timeout=timedelta(seconds=7200),
    priority_weight=int(10),
    bash_command=f" sh {dws_script_dir}/{table26}.sh" + " {{ ds }} " + curr_env
)
start >> check_table26 >> table26_task >> end

if __name__ == "__main__":
    dag.cli()
