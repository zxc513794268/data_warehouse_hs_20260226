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
    'DWH-KSA-DIM-DATA',
    default_args=default_args,
    schedule_interval="20 00 * * *",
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

##########01-dim_sa_pub_stock_basic_inf_df.py-start##########
table01 = "dim_sa_pub_stock_basic_inf_df"
check_table01 = TableCheckOperator(
    task_id='tableCheck_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sas_var_us_option_info_di', 'ods_ksa_hq_security_definition_df', 'ods_ksa_us_hq_security_definition_df',
           'dwd_sas_var_security_basic_info_di', 'dwd_sas_var_option_security_definition_df', 'ods_ksa_hq_general_security_definition_df','dwd_sas_var_saudi_market_data_df','dwd_sas_var_sahm_us_fo_cstm_shs_df'],
    retries=20,
    priority_weight=int(20),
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
    priority_weight=int(20),
    bash_command=f" sh {dim_script_dir}/{table01}.sh" + " {{ ds }} " + curr_env
)
start >> check_table01 >> table01_task >> end
###########01-dim_sa_pub_stock_basic_inf_df.py-end###########

##########02-dim_sa_pub_market_channel_df.py-start##########
table02 = "dim_sa_pub_market_channel_df"
check_table02 = TableCheckOperator(
    task_id='tableCheck_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ods_ksa_channel_market_channel_df", "ods_ksa_channel_market_channel_org_df"],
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
    bash_command=f" sh {dim_script_dir}/{table02}.sh" + " {{ ds }} " + curr_env
)
sync_task02 = BashOperator(
    task_id='SYNC-SR_%s' % (table02),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table02}.sh" + " {{ ds }} " + curr_env
)
start >> check_table02 >> table02_task >> sync_task02  >> end
###########02-dim_sa_pub_market_channel_df.py-end###########

##########03-dim_sa_pub_trade_date_df.py-start##########
table03 = "dim_sa_pub_trade_date_df"
check_table03 = TableCheckOperator(
    task_id='tableCheck_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ods_ksa_orionbroker_trading_calendar_date_df","ods_ksa_orionbroker_trading_calendar_date_api_df"],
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
    bash_command=f" sh {dim_script_dir}/{table03}.sh" + " {{ ds }} " + curr_env
)
sync_task03 = BashOperator(
    task_id='SYNC-SR_%s' % (table03),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table03}.sh" + " {{ ds }} " + curr_env
)
start >> check_table03 >> table03_task >> sync_task03 >> end
###########03-dim_sa_pub_trade_date_df.py-end###########

##########04-dim_sa_pub_settle_exchange_rate_df.py-start##########
table04 = "dim_sa_pub_settle_exchange_rate_df"

check_table04 = TableCheckOperator(
    task_id=f'tableCheck_{table04}',
    conn_id='airflow_db',
    database_type='mysql',
    depends_on_past=True,
    table=['ods_ksa_settle_exchange_rate_df'],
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
    # ding=[Developer.louzhu.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table04}.sh" + " {{ ds }} " + curr_env
)


sync_table04 = BashOperator(
    task_id='SYNC-SR_%s' % (table04),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table04}.sh" + " {{ ds }} " + curr_env
)



start >> check_table04 >> table04_task >> sync_table04 >> end
###########04-dim_sa_pub_settle_exchange_rate_df.py-end###########

##########05-dim_sa_app_einvoice_user_redo_di.py-start##########
table05 = "dim_sa_app_einvoice_user_redo_di"

check_table05 = TableCheckOperator(
    task_id=f'tableCheck_{table05}',
    conn_id='airflow_db',
    database_type='mysql',
    table=['dim_sa_pub_trade_date_df',
           'dwd_sas_trd_trade_rectify_msg_di',
           'dwd_sas_acc_base_money_account_di'],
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
    # ding=[Developer.louzhu.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table05}.sh" + " {{ ds }} " + curr_env
)

start >> check_table05 >> table05_task >> end
###########05-dim_sa_app_einvoice_user_redo_di.py-end###########

##########06-dim_sa_pub_plat_config_fee_di.py-start##########
table06 = "dim_sa_pub_plat_config_fee_di"

check_table06 = TableCheckOperator(
    task_id=f'tableCheck_{table06}',
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sas_ast_sys_plat_config_fee_di'],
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
    # ding=[Developer.louzhu.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table06}.sh" + " {{ ds }} " + curr_env
)

start >> check_table06 >> table06_task >> end
###########06-dim_sa_pub_plat_config_fee_di.py-end###########


##########07-dim_sa_data_member_appsflyer_di.py-start##########
table07 = "dim_sa_data_member_appsflyer_di"

check_table07 = TableCheckOperator(
    task_id=f'tableCheck_{table07}',
    conn_id='airflow_db',
    database_type='mysql',
    table=['dim_sa_chn_appsflyer_refine_data_matched_di',
           'ads_sa_appsflyer_in_app_events_report_di'],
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
    # ding=[Developer.louzhu.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table07}.sh" + " {{ ds }} " + curr_env
)

start >> check_table07 >> table07_task >> end
###########07-dim_sa_data_member_appsflyer_di.py-end###########

##########08-dim_sa_pub_merchant_channel_di.py-start##########
table08 = "dim_sa_pub_merchant_channel_di"

check_table08 = TableCheckOperator(
    task_id=f'tableCheck_{table08}',
    conn_id='airflow_db',
    database_type='mysql',
    table=['ods_ksa_cps_merchant_df','ods_ksa_channel_market_channel_ext_df'
           ,'ods_ksa_cps_merchant_channel_df','ods_sas_dict_code_value_df'],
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
    # ding=[Developer.byron.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table08}.sh" + " {{ ds }} " + curr_env
)
sync_task08 = BashOperator(
    task_id='SYNC-SR_%s' % (table08),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table08}.sh" + " {{ ds }} " + curr_env
)
start >> check_table08 >> table08_task >> sync_task08 >> end
###########08-dim_sa_pub_merchant_channel_di.py-end###########

##########09-dim_sa_trade_date_df.py-start##########
table09 = "dim_sa_trade_date_df"
table09_task = BashOperator(
    task_id=table09,
    dag=dag,
    # ding=[Developer.byron.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table09}.sh" + " {{ ds }} " + curr_env
)
start >> table09_task >> end
###########09-dim_sa_trade_date_df.py-end###########

##########10-dim_sa_pub_trade_date_new_df.py-start##########
# table10 = "dim_sa_pub_trade_date_new_df"
# check_table10 = TableCheckOperator(
#     task_id='tableCheck_%s' % (table10),
#     conn_id='airflow_db',
#     database_type='mysql',
#     table=["ods_orionbroker_trading_calendar_date_df","ods_orionbroker_trading_calendar_date_api_df"],
#     retries=20,
#     retry_delay=timedelta(minutes=3),
#     #   ding=[Developer.Seven.value],
#     ding_on_retry=False,
#     ding_on_failure=True,
#     dag=dag
# )
# table10_task = BashOperator(
#     task_id=table10,
#     dag=dag,
#     #       ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {dim_script_dir}/{table10}.sh" + " {{ ds }} " + curr_env
# )
# start >> check_table10 >> table10_task  >> end
###########10-dim_sa_pub_trade_date_new_df.py-end###########
table11 = "dim_sa_pub_data_dictionary_df"
sync_task11 = BashOperator(
    task_id='SYNC-SR_%s' % (table11),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table11}.sh" + " {{ ds }} " + curr_env
)
start >> sync_task11 >> end
###########12-dim_sa_chn_appsflyer_refine_data_di.py-end###########
table12 = "dim_sa_chn_appsflyer_refine_data_di"

check_table12 = TableCheckOperator(
    task_id=f'tableCheck_{table12}',
    conn_id='airflow_db',
    database_type='mysql',
    table=['dwd_sa_appsflyer_in_app_events_report_di'],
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
    # ding=[Developer.louzhu.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/{table12}.sh" + " {{ ds }} " + curr_env
)

table12_matched_task = BashOperator(
    task_id="dim_sa_chn_appsflyer_refine_data_matched_di",
    dag=dag,
    # ding=[Developer.louzhu.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {dim_script_dir}/dim_sa_chn_appsflyer_refine_data_matched_di.sh" + " {{ ds }} " + curr_env
)

start >> check_table12 >> table12_task >> table12_matched_task >> end

if __name__ == '__main__':
    dag.cli()
