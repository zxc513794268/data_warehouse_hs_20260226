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
    'DWH-KSA-ADS-REPORT',
    default_args=default_args,
    schedule_interval="40 00 * * *",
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

table01 = "ads_sa_bss_report_account_interest_log_di"

check_task01 = TableCheckOperator(
    task_id='tableCheck_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_client_penalty_inf_di", "dws_sas_pty_account_base_info_di",
           ],
    retries=30,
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

#######################################################################################################################################
# table02="ads_sa_bss_report_account_interest_log_di"

# check_task02 = TableCheckOperator(
#        task_id='tableCheck_%s' % (table02),
#        conn_id='airflow_db',
#        database_type='mysql',
#        table=["dwd_sas_trd_stock_trade_order_df", "dwd_sas_trd_us_trade_order_df", "dws_sas_pty_account_base_info_di",
#         "dwd_sas_pty_adviser_account_owner_df", "dwd_sas_pty_adviser_di",
#        "dws_sas_ast_client_stock_inf_di", "dwd_sas_pty_account_owner_info_di", "dwd_sas_var_us_option_info_df"],
#        retries=30,
#        retry_delay=timedelta(minutes=3),
#     #   ding=[Developer.Seven.value],
#        ding_on_retry=False,
#        ding_on_failure=True,
#        dag=dag
# )

# spark_task02=BashOperator(
#        task_id=table02,
#        dag=dag,
#       ding=[Developer.Seven.value],
#        execution_timeout=timedelta(seconds=3000),
#        priority_weight=int(10),
# bash_command=f" sh {ads_script_dir}/{table02}.sh" + " {{ ds }} " + curr_env
# )

# sync_task02 = BashOperator(
#        task_id='SYNC-SR_%s' % (table02),
#        dag=dag,
#         ding=[Developer.Seven.value],
#        execution_timeout=timedelta(seconds=3600),
# bash_command=f" sh {sr_script_dir}/table/{table02}.sh" + " {{ ds }} " + curr_env
#    )

# start >> check_task02 >> spark_task02 >>  sync_task02 >>  end


#######################################################################################################################################
table03 = "ads_sa_bss_report_active_client_month_di"

check_task03 = TableCheckOperator(
    task_id='tableCheck_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_account_base_info_di", "dws_sas_trd_client_fund_jour_di", "dws_sas_trd_client_stock_jour_di",
           "dws_sas_ast_client_fund_inf_di", "dws_sas_ast_client_stock_inf_di",
           "dwd_sas_pub_report_include_biz_code_df",
           "dim_sa_pub_trade_date_df"],
    retries=30,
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
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table03}.sh" + " {{ ds }} " + curr_env
)

start >> check_task03 >> spark_task03 >> sync_task03 >> end

#######################################################################################################################################
# table04="ads_sa_bss_report_ae_commission_rebate_di"

# check_task04 = TableCheckOperator(
#        task_id='tableCheck_%s' % (table04),
#        conn_id='airflow_db',
#        database_type='mysql',
#        table=["dwd_sas_trd_trade_view_for_app_di", "dws_sas_pty_account_base_info_di", "dwd_sas_acc_base_money_account_di",
#        "dwd_sas_agt_adviser_bonus_df", "dwd_sas_agt_asset_account_adviser_bonus_df",
#        "dwd_sas_pty_adviser_di", "dwd_sas_pty_adviser_account_owner_di","dwd_sas_pty_adviser_account_owner_log_di",
# "dwd_sas_trd_adviser_bonus_amount_di",
#        "dim_sa_pub_stock_basic_inf_df"],
#        retries=30,
#        retry_delay=timedelta(minutes=3),
#   ding=[Developer.Seven.value],
#        ding_on_retry=False,
#        ding_on_failure=True,
#        dag=dag
# )

# spark_task04=BashOperator(
#        task_id=table04,
#        dag=dag,
#       ding=[Developer.Seven.value],
#        execution_timeout=timedelta(seconds=3000),
#        priority_weight=int(10),
# bash_command=f" sh {ads_script_dir}/{table04}.sh" + " {{ ds }} " + curr_env
# )

# sync_task04 = BashOperator(
#        task_id='SYNC-SR_%s' % (table04),
#        dag=dag,
#         ding=[Developer.Seven.value],
#        execution_timeout=timedelta(seconds=3600),
# bash_command=f" sh {sr_script_dir}/table/{table04}.sh" + " {{ ds }} " + curr_env
#    )

# start >> check_task04 >> spark_task04 >>  sync_task04 >>  end


#######################################################################################################################################
table05 = "ads_sa_bss_report_cash_balance_summary_di"

check_task05 = TableCheckOperator(
    task_id='tableCheck_%s' % (table05),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_client_fund_inf_di", "dws_sas_ast_client_stock_inf_di",
           "dwd_sas_pty_adviser_account_owner_log_di",
           "dwd_sas_pty_adviser_di", "dim_sa_pub_settle_exchange_rate_df", "dws_sas_pty_user_info_df",
           "dws_sas_pty_account_base_info_di", "dim_sa_pub_trade_date_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task05 = BashOperator(
    task_id=table05,
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table05}.sh" + " {{ ds }} " + curr_env
)

sync_task05 = BashOperator(
    task_id='SYNC-SR_%s' % (table05),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table05}.sh" + " {{ ds }} " + curr_env
)

start >> check_task05 >> spark_task05 >> sync_task05 >> end

#######################################################################################################################################
# table06="ads_sa_bss_report_client_cash_debit_summary_di"

# check_task06 = TableCheckOperator(
#        task_id='tableCheck_%s' % (table06),
#        conn_id='airflow_db',
#        database_type='mysql',
#        table=["dwd_sas_ast_asset_money_balance_pat_di", "dws_sas_ast_client_fund_inf_di", "dws_sas_pty_account_base_info_di",
#        "dwd_sas_acc_base_money_account_di", "dwd_sas_acc_account_info_change_log_di"],
#        retries=30,
#        retry_delay=timedelta(minutes=3),
#   ding=[Developer.Seven.value],
#        ding_on_retry=False,
#        ding_on_failure=True,
#        dag=dag
# )

# spark_task06=BashOperator(
#        task_id=table06,
#        dag=dag,
#       ding=[Developer.Seven.value],
#       execution_timeout=timedelta(seconds=3000),
#       priority_weight=int(10),
# bash_command=f" sh {ads_script_dir}/{table06}.sh" + " {{ ds }} " + curr_env
# )

# sync_task06 = BashOperator(
#        task_id='SYNC-SR_%s' % (table06),
#        dag=dag,
#         ding=[Developer.Seven.value],
#        execution_timeout=timedelta(seconds=3600),
# bash_command=f" sh {sr_script_dir}/table/{table06}.sh" + " {{ ds }} " + curr_env
#   )

# start >> check_task06 >> spark_task06 >>  sync_task06 >>  end


#######################################################################################################################################
table09 = "ads_sa_bss_report_short_penalty_budget_di"

check_task09 = TableCheckOperator(
    task_id='tableCheck_%s' % (table09),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_short_penalty_detail_di", "dws_sas_pty_account_base_info_di",
           "dws_sas_var_stock_price_inf_di",
           "dim_sa_pub_stock_basic_inf_df", "dim_sa_pub_settle_exchange_rate_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task09 = BashOperator(
    task_id=table09,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table09}.sh" + " {{ ds }} " + curr_env
)

sync_task09 = BashOperator(
    task_id='SYNC-SR_%s' % (table09),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table09}.sh" + " {{ ds }} " + curr_env
)

start >> check_task09 >> spark_task09 >> sync_task09 >> end

#######################################################################################################################################
table11 = "ads_sa_bss_report_success_trade_detail_di"

check_task11 = TableCheckOperator(
    task_id='tableCheck_%s' % (table11),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_asset_money_balance_pat_di", "dws_sas_trd_client_trade_success_detail_di"
        , "dws_sas_pty_account_base_info_di", "dws_sas_trd_client_fund_jour_di"
        , "dwd_sas_pub_report_include_biz_code_df","dws_sas_ast_client_stock_inf_di"
        , "dim_sa_pub_trade_date_df", "dim_sa_trade_date_df"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task11 = BashOperator(
    task_id=table11,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table11}.sh" + " {{ ds }} " + curr_env
)

sync_task11 = BashOperator(
    task_id='SYNC-SR_%s' % (table11),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table11}.sh" + " {{ ds }} " + curr_env
)

start >> check_task11 >> spark_task11 >> sync_task11 >> end

#######################################################################################################################################
table12 = "ads_sa_bss_report_daily_transcation_summary_di"

check_task12 = TableCheckOperator(
    task_id='tableCheck_%s' % (table12),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dwd_sas_trd_hkex_trade_record_file_di",
           "dwd_sas_trd_us_trade_record_file_di", "dim_sa_pub_stock_basic_inf_df",
           "dws_sas_pty_account_base_info_di", "dim_sa_pub_trade_date_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task12 = BashOperator(
    task_id=table12,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table12}.sh" + " {{ ds }} " + curr_env
)

sync_task12 = BashOperator(
    task_id='SYNC-SR_%s' % (table12),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table12}.sh" + " {{ ds }} " + curr_env
)

start >> check_task12 >> spark_task12 >> sync_task12 >> end

#######################################################################################################################################
table13 = "ads_sa_bss_report_daily_transcation_summary_v2_di"

check_task13 = TableCheckOperator(
    task_id='tableCheck_%s' % (table13),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_pty_account_base_info_di",
           "dws_sas_var_stock_price_inf_di", "dim_sa_pub_trade_date_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task13 = BashOperator(
    task_id=table13,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table13}.sh" + " {{ ds }} " + curr_env
)

sync_task13 = BashOperator(
    task_id='SYNC-SR_%s' % (table13),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table13}.sh" + " {{ ds }} " + curr_env
)

start >> check_task13 >> spark_task13 >> sync_task13 >> end

#######################################################################################################################################
table14 = "ads_sa_bss_report_month_transcation_summary_di"

check_task14 = TableCheckOperator(
    task_id='tableCheck_%s' % (table14),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_bss_report_daily_transcation_summary_v2_di", "dim_sa_pub_trade_date_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task14 = BashOperator(
    task_id=table14,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table14}.sh" + " {{ ds }} " + curr_env
)

sync_task14 = BashOperator(
    task_id='SYNC-SR_%s' % (table14),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table14}.sh" + " {{ ds }} " + curr_env
)

start >> check_task14 >> spark_task14 >> sync_task14 >> end

#######################################################################################################################################
table16 = "ads_sa_bss_report_transaction_enquiry_di"

check_task16 = TableCheckOperator(
    task_id='tableCheck_%s' % (table16),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_success_entrust_di", "dwd_sas_trd_execution_report_di"
        , "dws_sas_pty_user_info_df", "dws_sas_pty_account_base_info_di", "dwd_sas_trd_trade_view_for_app_di"
        , "dim_sa_pub_stock_basic_inf_df", "dim_sa_pub_trade_date_df", "dwd_sas_trd_us_execution_report_di"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task16 = BashOperator(
    task_id=table16,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table16}.sh" + " {{ ds }} " + curr_env
)

sync_task16 = BashOperator(
    task_id='SYNC-SR_%s' % (table16),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table16}.sh" + " {{ ds }} " + curr_env
)

start >> check_task16 >> spark_task16 >> sync_task16 >> end

#######################################################################################################################################
# table20 = "ads_sa_bss_report_security_holding_pat_di"
#
# check_task20 = TableCheckOperator(
#     task_id='tableCheck_%s' % (table20),
#     conn_id='airflow_db',
#     database_type='mysql',
#     table=["dws_sas_ast_client_stock_inf_di", "dim_sa_pub_settle_exchange_rate_df", "dwd_sas_var_security_basic_info_df",
#            "dwd_sas_var_us_option_info_df", "dws_sas_pty_account_base_info_di"],
#     retries=30,
#     retry_delay=timedelta(minutes=3),
#     #   ding=[Developer.Byron.value],
#     ding_on_retry=False,
#     ding_on_failure=True,
#     dag=dag
# )
#
# spark_task20 = BashOperator(
#     task_id=table20,
#     dag=dag,
#     #       ding=[Developer.Byron.value],
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
# bash_command=f" sh {ads_script_dir}/{table20}.sh" + " {{ ds }} " + curr_env
# )
#
# sync_task20 = BashOperator(
#     task_id='SYNC-SR_%s' % (table20),
#     dag=dag,
#     #         ding=[Developer.Byron.value],
#     execution_timeout=timedelta(seconds=3600),
# bash_command=f" sh {sr_script_dir}/table/{table20}.sh" + " {{ ds }} " + curr_env
# )
#
# start >> check_task20 >> spark_task20 >> sync_task20 >> end

#######################################################################################################################################
table23 = "ads_sa_report_branch_holding_detail_pat_di"

check_task23 = TableCheckOperator(
    task_id='tableCheck_%s' % (table23),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_branch_holding_detail_pat_jour_di", "dim_sa_pub_settle_exchange_rate_df",
           "dwd_sas_agt_settle_margin_ratio_di",
           "dws_sas_var_stock_price_inf_di",
           "dws_sas_pty_account_base_info_di", "dws_sas_ast_client_stock_inf_di", "dim_sa_pub_stock_basic_inf_df",
           "dwd_sas_acc_asset_account_df", "dws_sas_ast_client_fund_inf_di"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task23 = BashOperator(
    task_id=table23,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table23}.sh" + " {{ ds }} " + curr_env
)

sync_task23 = BashOperator(
    task_id='SYNC-SR_%s' % (table23),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table23}.sh" + " {{ ds }} " + curr_env
)

start >> check_task23 >> spark_task23 >> sync_task23 >> end

#######################################################################################################################################
# table24="ads_sa_bss_report_client_movement_scenario_di"

# check_task24 = TableCheckOperator(
#        task_id='tableCheck_%s' % (table24),
#        conn_id='airflow_db',
#        database_type='mysql',
#        table=["dwd_sas_trd_money_account_balance_log_di","dim_sa_pub_settle_exchange_rate_df","dim_sa_pub_trade_date_df","dws_sas_pty_user_info_df","dwd_sas_pub_report_include_biz_code_df","dwd_sas_trd_trade_view_for_app_di","dwd_sas_ast_asset_money_balance_pat_di","dim_sa_pub_stock_basic_inf_df","dws_sas_pty_account_base_info_di"],
#        retries=30,
#        retry_delay=timedelta(minutes=3),
#   ding=[Developer.Seven.value],
#        ding_on_retry=False,
#        ding_on_failure=True,
#        dag=dag
# )
# spark_task24=BashOperator(
#        task_id=table24,
#        dag=dag,
#       ding=[Developer.Seven.value],
#        execution_timeout=timedelta(seconds=3000),
#        priority_weight=int(10),
# bash_command=f" sh {ads_script_dir}/{table24}.sh" + " {{ ds }} " + curr_env
# )

# sync_task24 = BashOperator(
#        task_id='SYNC-SR_%s' % (table24),
#        dag=dag,
#         ding=[Developer.Seven.value],
#        execution_timeout=timedelta(seconds=3600),
# bash_command=f" sh {sr_script_dir}/table/{table24}.sh" + " {{ ds }} " + curr_env
#    )

# start >> check_task24 >> spark_task24 >>  sync_task24 >>  endds_sa_app_einvoice_client_tax_data_di"
table25 = "ads_sa_app_einvoice_client_tax_data_di"

check_task25 = TableCheckOperator(
    task_id='tableCheck_%s' % (table25),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_trd_client_fund_jour_di", "dws_sas_pty_user_info_df",
           "dim_sa_pub_stock_basic_inf_df", "dwd_sas_pub_money_exchange_rate_df",
           "dwd_sas_pub_report_include_biz_code_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    # ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task25 = BashOperator(
    task_id=table25,
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table25}.sh" + " {{ ds }} " + curr_env
)

sync_task25 = BashOperator(
    task_id='SYNC-SR_%s' % (table25),
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table25}.sh" + " {{ ds }} " + curr_env
)

start >> check_task25 >> spark_task25 >> sync_task25 >> end

######################################################################################################################################


table26 = "ads_sa_bss_report_cross_trade_data_di"

check_task26 = TableCheckOperator(
    task_id='tableCheck_%s' % (table26),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_success_entrust_di", "dim_sa_pub_stock_basic_inf_df",
           "dws_sas_pty_account_base_info_di", "dim_sa_pub_trade_date_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    # ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task26 = BashOperator(
    task_id=table26,
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table26}.sh" + " {{ ds }} " + curr_env
)

sync_task26 = BashOperator(
    task_id='SYNC-SR_%s' % (table26),
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table26}.sh" + " {{ ds }} " + curr_env
)

start >> check_task26 >> spark_task26 >> sync_task26 >> end
######################################################################################################################################
table27 = "ads_sa_bss_report_trust_account_di"

check_task27 = TableCheckOperator(
    task_id='tableCheck_%s' % (table27),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_asset_money_balance_pat_di", "dws_sas_trd_client_trade_success_detail_di"
        , "dws_sas_pty_account_base_info_di", "dws_sas_trd_client_fund_jour_di"
        , "dwd_sas_pub_report_include_biz_code_df"
        , "dim_sa_pub_trade_date_df", "dim_sa_trade_date_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    # ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task27 = BashOperator(
    task_id=table27,
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table27}.sh" + " {{ ds }} " + curr_env
)

sync_task27 = BashOperator(
    task_id='SYNC-SR_%s' % (table27),
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table27}.sh" + " {{ ds }} " + curr_env
)

start >> check_task27 >> spark_task27 >> sync_task27 >> end

table28 = "ads_sa_app_einvoice_client_tax_data_redo_di"

check_task28 = TableCheckOperator(
    task_id='tableCheck_%s' % (table28),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_trd_client_fund_jour_di", "dws_sas_pty_user_info_df",
           "SYNC-SR_ads_sa_app_einvoice_client_tax_data_di", "dim_sa_app_einvoice_user_redo_di",
           "dim_sa_pub_stock_basic_inf_df", "dwd_sas_pub_money_exchange_rate_df",
           "dwd_sas_pub_report_include_biz_code_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    # ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task28 = BashOperator(
    task_id=table28,
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table28}.sh" + " {{ ds }} " + curr_env
)

sync_task28 = BashOperator(
    task_id='SYNC-SR_%s' % (table28),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table28}.sh" + " {{ ds }} " + curr_env
)

start >> check_task28 >> spark_task28 >> sync_task28 >> end
######################################################################################################################################

table29 = "ads_sa_app_einvoice_client_tax_data_redo_finish_di"

check_task29 = TableCheckOperator(
    task_id='tableCheck_%s' % (table29),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_ads_sa_app_einvoice_client_tax_data_di", "SYNC-SR_ads_sa_app_einvoice_client_tax_data_redo_di"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    # ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
check_monitor_task29 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (table29),
    conn_id='airflow_db',
    database_type='mysql',
    table=["monitor_ads_sa_app_einvoice_client_tax_data_di"],
    retries=50,
    dag=dag
)
data_check29 = DataCheckOperator(
    task_id='dataCheck_%s' % (table29),
    conn_id='airflow_db',
    database_type='mysql',
    dag_table_dict={
        'DWH-KSA-ADS-REPORT': ['ads_sa_app_einvoice_client_tax_data_di']
    },
    data_date_type="T-1",
    group_name=FeishuGroup.GROUP_INVOICE_SETTLEMENT.value,
    retries=1,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

sync_task29 = BashOperator(
    task_id='SYNC-SR_%s' % (table29),
    dag=dag,
    # ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table29}.sh" + " {{ ds }} " + curr_env
)

start >> check_task29 >> check_monitor_task29 >> data_check29 >> sync_task29 >> end
######################################################################################################################################
table30 = "ads_sa_bss_report_turnover_listing_di"

check_task30 = TableCheckOperator(
    task_id='tableCheck_%s' % (table30),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_ast_client_fund_inf_di"
        , "dws_sas_pty_account_base_info_di", "dim_sa_pub_settle_exchange_rate_df", "dim_sa_pub_trade_date_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task30 = BashOperator(
    task_id=table30,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table30}.sh" + " {{ ds }} " + curr_env
)

sync_task30 = BashOperator(
    task_id='SYNC-SR_%s' % (table30),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table30}.sh" + " {{ ds }} " + curr_env
)

start >> check_task30 >> spark_task30 >> sync_task30 >> end
######################################################################################################################################
table31 = "ads_sa_crm_suspicious_transactions_data_di"

check_task31 = TableCheckOperator(
    task_id='tableCheck_%s' % (table31),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_stock_trade_entrust_di", "dws_sas_var_stock_price_inf_di"
        , "dim_sa_pub_stock_basic_inf_df", "dws_sas_trd_client_asset_jour_inf_di", "dwd_sas_trd_us_trade_entrust_di"
        , "dwd_sas_acc_account_owner_relate_df", "dws_sas_pty_account_base_info_di"
        , "dws_sas_pty_user_info_df", "dwd_sas_trd_stock_trade_order_df", "dws_sas_ast_client_asset_inf_di"
        , "dwd_sas_var_hq_minutes_data_di", "dws_sas_trd_client_trade_success_detail_di",
           "dwd_sas_agt_biz_access_control_df"
        , "dim_sa_pub_settle_exchange_rate_df", "dim_sa_pub_trade_date_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task31 = BashOperator(
    task_id=table31,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table31}.sh" + " {{ ds }} " + curr_env
)

sync_task31 = BashOperator(
    task_id='SYNC-SR_%s' % (table31),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table31}.sh" + " {{ ds }} " + curr_env
)

start >> check_task31 >> spark_task31 >> sync_task31 >> end
######################################################################################################################################
table32 = "ads_sa_bss_report_stock_overdrawn_di"

check_task32 = TableCheckOperator(
    task_id='tableCheck_%s' % (table32),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_client_stock_inf_di", "dws_sas_pty_account_base_info_di"
        , "dwd_sas_agt_settle_margin_ratio_di"
           ],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task32 = BashOperator(
    task_id=table32,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table32}.sh" + " {{ ds }} " + curr_env
)

sync_task32 = BashOperator(
    task_id='SYNC-SR_%s' % (table32),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table32}.sh" + " {{ ds }} " + curr_env
)

start >> check_task32 >> spark_task32 >> sync_task32 >> end
######################################################################################################################################
table33 = "ads_sa_bss_report_client_analysis_turnover_di"

check_task33 = TableCheckOperator(
    task_id='tableCheck_%s' % (table33),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_ast_client_fund_inf_di",
           "dws_sas_pty_account_base_info_di", "dim_sa_pub_settle_exchange_rate_df",
           "dim_sa_pub_trade_date_df", "dws_sas_pty_user_info_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task33 = BashOperator(
    task_id=table33,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table33}.sh" + " {{ ds }} " + curr_env
)

sync_task33 = BashOperator(
    task_id='SYNC-SR_%s' % (table33),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table33}.sh" + " {{ ds }} " + curr_env
)

start >> check_task33 >> spark_task33 >> sync_task33 >> end

######################################################################################################################################
table34 = "ads_sa_bss_report_trade_amount_edi_di"

check_task34 = TableCheckOperator(
    task_id='tableCheck_%s' % (table34),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_pty_account_base_info_di"
        , "dws_sas_pty_user_info_df", "dim_sa_pub_trade_date_df"
           ],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task34 = BashOperator(
    task_id=table34,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table34}.sh" + " {{ ds }} " + curr_env
)

start >> check_task34 >> spark_task34 >> end

######################################################################################################################################
table36 = "ads_sa_bss_report_interest_income_summary_di"

check_task36 = TableCheckOperator(
    task_id='tableCheck_%s' % (table36),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_fund_jour_di", "dws_sas_pty_account_base_info_di"
        , "dim_sa_pub_trade_date_df", "dim_sa_pub_settle_exchange_rate_df"
           ],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task36 = BashOperator(
    task_id=table36,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table36}.sh" + " {{ ds }} " + curr_env
)

sync_task36 = BashOperator(
    task_id='SYNC-SR_%s' % (table36),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table36}.sh" + " {{ ds }} " + curr_env
)

start >> check_task36 >> spark_task36 >> sync_task36 >> end
######################################################################################################################################
table37 = "ads_sa_bss_report_option_transaction_di"

check_task37 = TableCheckOperator(
    task_id='tableCheck_%s' % (table37),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_pty_account_base_info_di"
        , "dwd_sas_pty_adviser_di", "dwd_sas_pty_adviser_account_owner_di", "dim_sa_pub_stock_basic_inf_df"
        , "dwd_sas_var_us_option_info_di"
           ],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task37 = BashOperator(
    task_id=table37,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table37}.sh" + " {{ ds }} " + curr_env
)

sync_task37 = BashOperator(
    task_id='SYNC-SR_%s' % (table37),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table37}.sh" + " {{ ds }} " + curr_env
)

start >> check_task37 >> spark_task37 >> sync_task37 >> end

######################################################################################################################################
table38 = "ads_sa_bss_report_option_exercise_di"

check_task38 = TableCheckOperator(
    task_id='tableCheck_%s' % (table38),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_pty_account_base_info_di"
        , "dwd_sas_ast_us_option_exercise_record_di", "dws_sas_var_stock_price_inf_di", "dwd_sas_var_us_option_info_di"
           ],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task38 = BashOperator(
    task_id=table38,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table38}.sh" + " {{ ds }} " + curr_env
)

sync_task38 = BashOperator(
    task_id='SYNC-SR_%s' % (table38),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table38}.sh" + " {{ ds }} " + curr_env
)

start >> check_task38 >> spark_task38 >> sync_task38 >> end

######################################################################################################################################
table39 = "ads_sa_bss_report_option_holding_di"

check_task39 = TableCheckOperator(
    task_id='tableCheck_%s' % (table39),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_branch_holding_detail_pat_jour_di", "dws_sas_pty_account_base_info_di",
           "dws_sas_ast_client_stock_inf_di", "dim_sa_pub_stock_basic_inf_df",
           "dws_sas_var_stock_price_inf_di", "dws_sas_pty_user_info_df", "dwd_sas_trd_trade_view_for_app_di",
           "dwd_sas_pty_fix_account_df"
           ],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task39 = BashOperator(
    task_id=table39,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table39}.sh" + " {{ ds }} " + curr_env
)

sync_task39 = BashOperator(
    task_id='SYNC-SR_%s' % (table39),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table39}.sh" + " {{ ds }} " + curr_env
)

start >> check_task39 >> spark_task39 >> sync_task39 >> end

################################
table40 = "ads_sa_bss_report_margin_load_balance_summary_di"

check_task40 = TableCheckOperator(
    task_id='tableCheck_%s' % (table40),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_asset_money_balance_pat_di", "dws_sas_ast_client_stock_inf_di",
           "dws_sas_pty_account_base_info_di", "dws_sas_ast_client_margin_contract_fee_di",
           "dws_sas_ast_client_fund_inf_di", "dim_sa_pub_settle_exchange_rate_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task40 = BashOperator(
    task_id=table40,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table40}.sh" + " {{ ds }} " + curr_env
)

sync_task40 = BashOperator(
    task_id='SYNC-SR_%s' % (table40),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table40}.sh" + " {{ ds }} " + curr_env
)

start >> check_task40 >> spark_task40 >> sync_task40 >> end
######################################################################################################################################
table41 = "ads_sa_bss_report_settlement_and_overdue_di"

check_task41 = TableCheckOperator(
    task_id='tableCheck_%s' % (table41),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_settlement_trade_detail_di", "dim_sa_pub_trade_date_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task41 = BashOperator(
    task_id=table41,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table41}.sh" + " {{ ds }} " + curr_env
)

sync_task41 = BashOperator(
    task_id='SYNC-SR_%s' % (table41),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table41}.sh" + " {{ ds }} " + curr_env
)

start >> check_task41 >> spark_task41 >> sync_task41 >> end
######################################################################################################################################

table42 = "ads_sa_bss_report_stock_holding_risk_di"

check_task42 = TableCheckOperator(
    task_id='tableCheck_%s' % (table42),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_settle_exchange_rate_df", "dws_sas_ast_client_stock_inf_di", "dws_sas_ast_client_fund_inf_di",
           "dws_sas_pty_user_info_df", "dim_sa_pub_stock_basic_inf_df", "dws_sas_pty_account_base_info_di"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task42 = BashOperator(
    task_id=table42,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table42}.sh" + " {{ ds }} " + curr_env
)

sync_task42 = BashOperator(
    task_id='SYNC-SR_%s' % (table42),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table42}.sh" + " {{ ds }} " + curr_env
)

start >> check_task42 >> spark_task42 >> sync_task42 >> end

################################
table43 = "ads_sa_bss_report_stock_margin_control_di"

check_task43 = TableCheckOperator(
    task_id='tableCheck_%s' % (table43),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_client_stock_inf_di", "dws_sas_pty_account_base_info_di", "dim_sa_pub_stock_basic_inf_df",
           "dws_sas_var_stock_price_inf_di",
           "dwd_sas_ast_short_penalty_detail_di"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task43 = BashOperator(
    task_id=table43,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table43}.sh" + " {{ ds }} " + curr_env
)

sync_task43 = BashOperator(
    task_id='SYNC-SR_%s' % (table43),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table43}.sh" + " {{ ds }} " + curr_env
)

start >> check_task43 >> spark_task43 >> sync_task43 >> end

table44 = "ads_sa_bss_report_fund_margin_control_di"

check_task44 = TableCheckOperator(
    task_id='tableCheck_%s' % (table44),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_client_fund_inf_di", "dws_sas_pty_account_base_info_di",
           "dws_sas_trd_client_trade_success_detail_di",
           "dws_sas_var_stock_price_inf_di", "dws_sas_pty_user_info_df", "dws_sas_ast_client_stock_inf_di",
           "dwd_sas_ast_short_penalty_detail_di", "dwd_sas_ast_customer_interest_log_di",
           "dwd_sas_trd_option_expire_risk_di",
           "ads_sa_bss_report_stock_margin_control_di", "dwd_sas_agt_control_valve_di",
           "dim_sa_pub_stock_basic_inf_df"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task44 = BashOperator(
    task_id=table44,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table44}.sh" + " {{ ds }} " + curr_env
)

sync_task44 = BashOperator(
    task_id='SYNC-SR_%s' % (table44),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table44}.sh" + " {{ ds }} " + curr_env
)

spark_task43 >> check_task44 >> spark_task44 >> sync_task44 >> end

# ======================================================================================================================

table45 = "ads_sa_bss_report_client_master_data_df"

check_task45 = TableCheckOperator(
    task_id='tableCheck_%s' % (table45),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_pty_customer_base_info_df", "dws_sas_pub_user_first_data_df",
           "dwd_sas_pty_customer_identity_info_df", "dwd_sas_acc_customer_asset_account_df",
           "dwd_sas_acc_base_money_account_di",
           "dws_sas_pty_account_apply_info_df", "dwd_sas_pty_account_owner_di", "dwd_sa_agt_score_audit_record_di",
           "dwd_agt_member_fee_log_df", "dwd_sa_pty_customer_investment_profile_di", "dwd_sas_agt_margin_contract_di"],
    retries=20,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task45 = BashOperator(
    task_id=table45,
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table45}.sh" + " {{ ds }} " + curr_env
)

sync_task45 = BashOperator(
    task_id='SYNC-SR_%s' % (table45),
    dag=dag,
    execution_timeout=timedelta(minutes=90),
    retry_delay=timedelta(minutes=5),
    bash_command=f" sh {sr_script_dir}/table/{table45}.sh" + " {{ ds }} " + curr_env
)

start >> check_task45 >> spark_task45 >> sync_task45 >> end

# =======================================================================================================================

table46 = "ads_sa_bss_report_client_margin_call_history_di"

check_task46 = TableCheckOperator(
    task_id='tableCheck_%s' % (table46),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_settle_exchange_rate_df","dws_sas_trd_client_asset_jour_inf_di","dws_sas_trd_client_success_entrust_di",
           "dwd_sas_agt_settle_margin_ratio_di","dwd_sas_trd_stock_trade_order_df","dwd_sas_trd_us_trade_order_df",
           "dws_sas_ast_client_asset_inf_di","ads_sa_bss_report_fund_margin_control_di","dwd_sas_agt_risk_notify_df",
           "dim_sa_pub_trade_date_df","dws_sas_trd_client_fund_jour_di","dws_sas_pty_user_info_df"],
    retries=20,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task46 = BashOperator(
    task_id=table46,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table46}.sh" + " {{ ds }} " + curr_env
)

sync_task46 = BashOperator(
    task_id='SYNC-SR_%s' % (table46),
    dag=dag,
    execution_timeout=timedelta(minutes=90),
    retry_delay=timedelta(minutes=5),
    bash_command=f" sh {sr_script_dir}/table/{table46}.sh" + " {{ ds }} " + curr_env
)

start >> check_task46 >> spark_task46 >> sync_task46 >> end

# =======================================================================================================================

table47 = "ads_sa_bss_report_margin_contract_fee_di"

check_task47 = TableCheckOperator(
    task_id='tableCheck_%s' % (table47),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_client_margin_contract_fee_di", "dws_sas_pty_user_info_df"],
    retries=20,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task47 = BashOperator(
    task_id=table47,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table47}.sh" + " {{ ds }} " + curr_env
)

sync_task47 = BashOperator(
    task_id='SYNC-SR_%s' % (table47),
    dag=dag,
    execution_timeout=timedelta(minutes=90),
    retry_delay=timedelta(minutes=5),
    bash_command=f" sh {sr_script_dir}/table/{table47}.sh" + " {{ ds }} " + curr_env
)

start >> check_task47 >> spark_task47 >> sync_task47 >> end

# =======================================================================================================================

table48 = "ads_sa_bss_report_mutual_fund_investing_di"

check_task48 = TableCheckOperator(
    task_id='tableCheck_%s' % (table48),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_agt_margin_contract_di", "dws_sas_pty_user_info_df", "dwd_sas_acc_asset_account_df",
           "dwd_sas_acc_customer_asset_account_df", "dws_sas_pub_user_first_data_df",
           "dwd_sa_agt_score_audit_record_di", "dwd_sas_trd_money_account_balance_log_di",
           "dwd_sas_pub_report_include_biz_code_df"],
    retries=20,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task48 = BashOperator(
    task_id=table48,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table48}.sh" + " {{ ds }} " + curr_env
)

sync_task48 = BashOperator(
    task_id='SYNC-SR_%s' % (table48),
    dag=dag,
    execution_timeout=timedelta(minutes=90),
    retry_delay=timedelta(minutes=5),
    bash_command=f" sh {sr_script_dir}/table/{table48}.sh" + " {{ ds }} " + curr_env
)

start >> check_task48 >> spark_task48 >> sync_task48 >> end

# =======================================================================================================================

if __name__ == "__main__":
    dag.cli()
