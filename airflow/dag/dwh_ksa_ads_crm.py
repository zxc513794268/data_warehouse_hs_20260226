from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
from airflow.exceptions import AirflowException
from airflow.operators.http_operator import SimpleHttpOperator

from utils.developer import Developer
import os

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
    'retries': 5,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-ADS-CRM',
    default_args=default_args,
    schedule_interval="40 03 * * *",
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
def flagMark(init_date, task_name, **kwargs):
    insert_sql = "insert into sahm_ads.ads_task_finish_result_df(init_date,task_name,finish_status) values('%s','%s',1)" % (init_date, task_name)
    print(insert_sql)
    with MySqlHook(mysql_conn_id='starrocks_ro').get_cursor() as cursor:
        cursor.execute(insert_sql)
    print("task finish Flag Insert Successfully!")

def flagMarkNew(init_date, task_name, **kwargs):
    insert_sql = "insert into sahm_ads.ads_task_finish_result_df(init_date,task_name,finish_status) values('%s','%s',1)" % (init_date, task_name)
    print(insert_sql)
    with MySqlHook(mysql_conn_id='starrocks_ro_new2').get_cursor() as cursor:
        cursor.execute(insert_sql)
    print("starrocks_ro_new2 task finish Flag Insert Successfully!")

def flagMarkNewWithMarket(init_date, task_name,market, **kwargs):
    insert_sql = "insert into sahm_ads.ads_task_finish_result_df(init_date,task_name,finish_status,market) values('%s','%s',1,%d)" % (init_date, task_name,market)
    print(insert_sql)
    with MySqlHook(mysql_conn_id='starrocks_ro_new2').get_cursor() as cursor:
        cursor.execute(insert_sql)
    print("starrocks_ro_new2 task finish Flag Insert Successfully!")
# ========================================================================================

table01 = "ads_sa_app_history_stock_trade_order_di"
check_table01 = TableCheckOperator(
    task_id='tableCheck_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_us_trade_order_df", "dwd_sas_var_security_basic_info_di", "dwd_sas_trd_stock_trade_order_df"],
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
# ========================================================================================
table02 = "ads_sa_crm_cps_user_data_di"
table02_v2 = "ads_sa_crm_cps_user_data_df"
check_table02 = TableCheckOperator(
    task_id='tableCheck_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_user_info_df", "dws_sas_pub_user_first_data_df"
            ,"dws_sas_ast_client_asset_inf_di","dwd_sas_pty_customer_base_info_df","dwd_sas_pty_account_owner_di"
            ,"dws_sas_trd_client_asset_jour_inf_di","dwd_sas_pty_member_df"],
    retries=100,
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
    bash_command=f" sh {ads_script_dir}/{table02}.sh" + " {{ ds }} " + curr_env
)
sync_task02 = BashOperator(
    task_id='SYNC-SR_%s' % (table02),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=7200),
    bash_command=f" sh {sr_script_dir}/table/{table02}.sh" + " {{ ds }} " + curr_env
)
sync_task02_v2 = BashOperator(
    task_id='SYNC-SR_%s' % (table02_v2),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=7200),
    bash_command=f" sh {sr_script_dir}/table/{table02_v2}.sh" + " {{ ds }} " + curr_env
)
flag_task02 = PythonOperator(
    task_id='flagMark_%s' % (table02),
    dag=dag,
    provide_context=True,
    python_callable=flagMark,
    op_kwargs={"init_date": "{{ ds }}","task_name": "cps_user_data"},

)
flag_task02_new = PythonOperator(
    task_id='flagMarkNew_%s' % (table02),
    dag=dag,
    provide_context=True,
    python_callable=flagMarkNew,
    op_kwargs={"init_date": "{{ ds }}","task_name": "cps_user_data"},

)
cache_ads_sa_crm_cps_user_data_di = SimpleHttpOperator(
    task_id='cache_ads_sa_crm_cps_user_data_di',
    method='GET',  # 或 'GET' 根据你的需求
    http_conn_id='light_api',  # 需要在Airflow中配置相应的连接
    endpoint='lightApi/api/cache/24',  # 替换为实际的API端点
    retries=3,
    retry_delay=timedelta(minutes=5),
    dag=dag
)
start >> check_table02 >> table02_task >> sync_task02
sync_task02 >> sync_task02_v2 >> flag_task02 >> flag_task02_new >>  end
sync_task02 >> cache_ads_sa_crm_cps_user_data_di >> end
# ========================================================================================

table03 = "ads_sa_crm_report_client_info_01_mi"
check_table03 = TableCheckOperator(
    task_id='tableCheck_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_crm_report_client_detail_di", "dwd_sas_pty_customer_address_info_df",
           "dwd_sas_pty_customer_base_info_df", "dwd_sas_agt_quote_statement_data_df",
           "dwd_sas_agt_biz_access_control_df","dwd_sas_agt_hq_permission_address_info_df","dwd_sa_pub_dict_region_sa_df","dwd_sas_pty_member_df"],
    retries=50,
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
    bash_command=f" sh {ads_script_dir}/{table03}.sh" + " {{ ds }} " + curr_env
)

sync_task03 = BashOperator(
    task_id='SYNC-SR_%s' % (table03),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table03}.sh" + " {{ ds }} " + curr_env
)

start >> check_table03 >> table03_task >> sync_task03 >> end

# ========================================================================================


table04 = "ads_sa_crm_report_client_info_02_mi"
check_table04 = TableCheckOperator(
    task_id='tableCheck_%s' % (table04),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_crm_report_client_detail_di", "dwd_sas_pty_customer_address_info_df",
           "dwd_sas_pty_customer_base_info_df", "dwd_sas_agt_quote_statement_data_df",
           "dwd_sas_agt_biz_access_control_df","dwd_sas_agt_hq_permission_address_info_df","dwd_sa_pub_dict_region_sa_df","dwd_sas_pty_member_df"],
    retries=50,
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
    bash_command=f" sh {ads_script_dir}/{table04}.sh" + " {{ ds }} " + curr_env
)

sync_task04 = BashOperator(
    task_id='SYNC-SR_%s' % (table04),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table04}.sh" + " {{ ds }} " + curr_env
)

start >> check_table04 >> table04_task >> sync_task04 >> end

# ========================================================================================
table05 = "ads_sa_crm_report_client_detail_di"
check_table05 = TableCheckOperator(
    task_id='tableCheck_%s' % (table05),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sas_trd_market_visit_log_di','dwd_sas_var_us_security_definition_df','dwd_sas_pty_customer_base_info_df','dwd_sas_pty_customer_address_info_df','dim_sa_pub_trade_date_df','dwd_sas_pty_member_df'],
    retries=50,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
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
    bash_command=f" sh {ads_script_dir}/{table05}.sh" + " {{ ds }} " + curr_env
)

sync_task05 = BashOperator(
    task_id='SYNC-SR_%s' % (table05),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table05}.sh" + " {{ ds }} " + curr_env
)

start >> check_table05 >> table05_task >> sync_task05 >> end

# ========================================================================================
table08 = "ads_sa_crm_cps_settlement_commission_di"
check_table08 = TableCheckOperator(
    task_id='tableCheck_%s' % (table08),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_settlement_trade_detail_di","dws_sas_trd_client_trade_success_detail_di"
    ,"dws_sas_trd_client_success_entrust_di","dim_sa_pub_trade_date_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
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
    bash_command=f" sh {ads_script_dir}/{table08}.sh" + " {{ ds }} " + curr_env
)

sync_task08 = BashOperator(
    task_id='SYNC-SR_%s' % (table08),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table08}.sh" + " {{ ds }} " + curr_env
)
flag_task08 = PythonOperator(
    task_id='flagMark_%s' % (table08),
    dag=dag,
    provide_context=True,
    python_callable=flagMark,
    op_kwargs={"init_date": "{{ ds }}","task_name": "cps_settlement_commission"},

)

flag_task08_new = PythonOperator(
    task_id='flagMarkNew_%s' % (table08),
    dag=dag,
    provide_context=True,
    python_callable=flagMarkNew,
    op_kwargs={"init_date": "{{ ds }}","task_name": "cps_settlement_commission"},

)

start >> check_table08 >> table08_task >> sync_task08 >> flag_task08 >> flag_task08_new >> end

# ========================================================================================

table09 = "ads_sa_ast_client_asset_inf_di"

check_table09 = TableCheckOperator(
    task_id='tableCheck_%s' % (table09),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_client_asset_inf_di", "dim_sa_pub_settle_exchange_rate_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

sync_task09 = BashOperator(
    task_id='SYNC-SR_%s' % (table09),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table09}.sh" + " {{ ds }} " + curr_env
)

flag_task09_new = PythonOperator(
    task_id='flagMarkNew_%s' % (table09),
    dag=dag,
    provide_context=True,
    python_callable=flagMarkNew,
    op_kwargs={"init_date": "{{ ds }}","task_name": "asset_update"},

)

start >> check_table09 >> sync_task09 >> flag_task09_new >> end
# ======================================================================================================================

table10 = "ads_sa_crm_card_multi_record_df"

check_table10 = TableCheckOperator(
    task_id='tableCheck_%s' % (table10),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_pty_member_df", "dwd_sas_agt_member_bank_card_df","dwd_sas_pty_customer_base_info_df"
        ,"dwd_sas_agt_member_money_withdraw_df","dwd_sas_agt_member_money_deposit_df"
        # ,"dwd_sas_agt_broker_bank_arrival_record_df"
        ],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
table10_task = BashOperator(
    task_id=table10,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table10}.sh" + " {{ ds }} " + curr_env
)
sync_task10 = BashOperator(
    task_id='SYNC-SR_%s' % (table10),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table10}.sh" + " {{ ds }} " + curr_env
)

start >> check_table10 >> table10_task >> sync_task10 >> end
# ======================================================================================================================

table11 = "ads_sa_crm_card_multi_binding_df"

check_table11 = TableCheckOperator(
    task_id='tableCheck_%s' % (table11),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_pty_member_df", "dwd_sas_agt_member_bank_card_df","dwd_sas_pty_customer_base_info_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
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
    bash_command=f" sh {ads_script_dir}/{table11}.sh" + " {{ ds }} " + curr_env
)

sync_task11 = BashOperator(
    task_id='SYNC-SR_%s' % (table11),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table11}.sh" + " {{ ds }} " + curr_env
)

start >> check_table11 >> table11_task >> sync_task11 >> end

# ======================================================================================================================

table12 = "ads_sa_pfk_account_info"

check_table12 = TableCheckOperator(
    task_id='tableCheck_%s' % (table12),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_agt_account_apply_df","dwd_sas_acc_customer_fund_account_df","dwd_sa_pty_account_apply_iam_data_di","dwd_sa_pty_customer_work_info_di","dwd_sa_pty_customer_financial_profile_di","dwd_sa_pty_customer_investment_profile_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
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
    bash_command=f" sh {ads_script_dir}/{table12}.sh" + " {{ ds }} " + curr_env
)

sync_task12 = BashOperator(
    task_id='SYNC-SR_%s' % (table12),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table12}.sh" + " {{ ds }} " + curr_env
)

start >> check_table12 >> table12_task >> sync_task12 >> end
# ======================================================================================================================

table13 = "ads_sa_app_order_realized_pnl_di"

check_table13 = TableCheckOperator(
    task_id='tableCheck_%s' % (table13),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_trade_cost_detail_di","dwd_sas_trd_stock_trade_order_df","dim_sa_pub_stock_basic_inf_df","dim_sa_pub_trade_date_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table13_task = BashOperator(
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
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table13}.sh" + " {{ ds }} " + curr_env
)

flag_task13_new = PythonOperator(
    task_id='flagMarkNew_%s' % (table13),
    dag=dag,
    provide_context=True,
    python_callable=flagMarkNewWithMarket,
    op_kwargs={"init_date": "{{ ds }}","task_name": "app_orderid_pnl","market":10},

)


cache_ads_sa_app_order_realized_pnl_di = SimpleHttpOperator(
    task_id='cache_ads_sa_app_order_realized_pnl_di',
    method='GET',  # 或 'GET' 根据你的需求
    http_conn_id='light_api',  # 需要在Airflow中配置相应的连接
    endpoint='lightApi/api/cache/498',  # 替换为实际的API端点
    retries=3,
    retry_delay=timedelta(minutes=5),
    dag=dag
)
start >> check_table13 >> table13_task >> sync_task13 >> flag_task13_new >> cache_ads_sa_app_order_realized_pnl_di  >> end


# ======================================================================================================================

table14 = "ads_sa_crm_client_asset_jour_di"

check_table14 = TableCheckOperator(
    task_id='tableCheck_%s' % (table14),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_asset_jour_inf_di","dim_sa_pub_settle_exchange_rate_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
    #   ding=[Developer.Seven.value],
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
    bash_command=f" sh {ads_script_dir}/{table14}.sh" + " {{ ds }} " + curr_env
)

sync_task14 = BashOperator(
    task_id='SYNC-SR_%s' % (table14),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table14}.sh" + " {{ ds }} " + curr_env
)

start >> check_table14 >> table14_task >> sync_task14 >> end

# ======================================================================================================================

table15 = "ads_sa_fin_member_hq_visit_report_mi"

check_table15 = TableCheckOperator(
    task_id='tableCheck_%s' % (table15),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_crm_report_client_info_01_mi", "ads_sa_crm_report_client_info_02_mi",
           "dwd_sas_trd_member_hq_permission_log_di", "dwd_sas_agt_member_hq_permission_df",
           "dwd_mkt_coupon_template_df", "dwd_sa_mkt_coupon_field_i18n_df", "dwd_sa_trd_mall_order_item_di",
           "dwd_sa_pty_mall_product_df", "dwd_sa_pty_mall_quote_product_i18n_df", "dwd_mkt_member_coupon_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

table15_task = BashOperator(
    task_id=table15,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table15}.sh" + " {{ ds }} " + curr_env
)

start >> check_table15 >> table15_task >> end

# =======================================================================================================================

table16 = "ads_sa_app_trade_order_merge_df"

check_table16 = TableCheckOperator(
    task_id='tableCheck_%s' % (table16),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_us_trade_order_df","dwd_sas_trd_stock_trade_order_df","dwd_sas_var_security_basic_info_di",
           "dwd_sas_trd_cond_order_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    on_success_callback=success_callback,
    #   ding=[Developer.Seven.value],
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
    bash_command=f" sh {ads_script_dir}/{table16}.sh" + " {{ ds }} " + curr_env
)

sync_task16 = BashOperator(
    task_id='SYNC-SR_%s' % (table16),
    dag=dag,
    execution_timeout=timedelta(seconds=7200),
    bash_command=f" sh {sr_script_dir}/table/{table16}.sh" + " {{ ds }} " + curr_env
)

start >> check_table16 >> table16_task >> sync_task16 >> end


if __name__ == '__main__':
    dag.cli()
