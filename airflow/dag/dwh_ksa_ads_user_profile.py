from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from airflow.operators.http_operator import SimpleHttpOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
from airflow.exceptions import AirflowException
from utils.developer import Developer
from utils.phone_bot import call_up
from datetime import datetime, timedelta, time as time_
from airflow.sensors.time_sensor import TimeSensor
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
ads_script_dir = Variable.get("ads_script")
userprofile_script_dir = Variable.get("spark_userprofile_script")
sr_script_dir = Variable.get("sr_script")
portrait_code = Variable.get("portrait_open_api_code")

# from datahub_provider.lineage.datahub import DatahubLineageBackend
import random

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 30,
    'retry_delay': timedelta(minutes=5),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-ADS-USER-PROFILE',
    default_args=default_args,
    schedule_interval="00 01 * * *",
    concurrency=6,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)
mid = DummyOperator(
    task_id='mid',
    dag=dag
)
end = DummyOperator(
    task_id='end',
    dag=dag
)

load_finish = 'ads_gl_common_data_finish_result'
sync_load_finish = BashOperator(
    task_id='SYNC-SR_%s' % (load_finish),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{load_finish}.sh" + " {{ ds }} " + curr_env
)

# ========================================================================================

# ========================================================================================
table01 = "ads_sa_user_profile_core_behavior_df"
check_table01 = TableCheckOperator(
    task_id='tableCheck_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pub_user_first_data_df", "dws_sas_trd_client_asset_jour_inf_di",
           "dws_sas_trd_client_success_entrust_di","dwd_sas_agt_account_apply_data_df"
        ,"dim_sa_pub_settle_exchange_rate_df","dws_sas_ast_client_asset_inf_di"
        ,"dws_sas_trd_client_trade_success_detail_di","dwd_sas_agt_member_arrival_refund_df"
        ,"dwd_sas_agt_account_apply_df","dwd_sas_acc_account_apply_reject_di"
        ,"dwd_sas_agt_broker_bank_arrival_record_df"],
    retries=30,
    retry_delay=timedelta(minutes=5),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task01 = BashOperator(
    task_id=table01,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=7200),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table01}.sh" + " {{ ds }} " + curr_env
)

load_task01 = BashOperator(
    task_id='LOAD_%s' % (table01),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table01}.sh" + " {{ ds }} " + curr_env
)

start >> check_table01 >> spark_task01 >> load_task01
# ========================================================================================


table02 = "ads_sa_user_profile_user_base_information_df"

check_task02 = TableCheckOperator(
    task_id='tableCheck_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_user_info_df", "dws_sas_pty_account_apply_info_df", "dwd_sas_pty_member_ext_df"
           ,"dwd_sas_pty_customer_identity_info_df","dwd_mkt_member_coupon_df"],
    retries=30,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task02 = BashOperator(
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
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table02}.sh" + " {{ ds }} " + curr_env
)

load_task02 = BashOperator(
    task_id='LOAD_%s' % (table02),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table02}.sh" + " {{ ds }} " + curr_env
)

start >> check_task02 >> spark_task02 >> sync_task02 >> mid
# =======================================================================================================================
table03 = "ads_sa_user_profile_transaction_information_df"
check_table03 = TableCheckOperator(
    task_id='tableCheck_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dim_sa_pub_settle_exchange_rate_df"],
    retries=30,
    retry_delay=timedelta(minutes=5),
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
load_task03 = BashOperator(
    task_id='LOAD_%s' % (table03),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table03}.sh" + " {{ ds }} " + curr_env
)

start >> check_table03 >> spark_task03 >> mid
# ========================================================================================

table04 = "ads_sa_user_profile_asset_attribute_di"

check_task04 = TableCheckOperator(
    task_id='tableCheck_%s' % (table04),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_settle_exchange_rate_df", "dws_sas_ast_client_asset_inf_di", "dim_sa_pub_trade_date_df",
           "dws_sas_trd_client_asset_jour_inf_di", "dws_sas_pub_user_first_data_df"],
    retries=30,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task04 = BashOperator(
    task_id=table04,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table04}.sh" + " {{ ds }} " + curr_env
)

load_task04 = BashOperator(
    task_id='LOAD_%s' % (table04),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table04}.sh" + " {{ ds }} " + curr_env
)

start >> check_task04 >> spark_task04 >> mid

# ========================================================================================

table05 = "ads_sa_user_profile_marketing_attribute_di"

check_task05 = TableCheckOperator(
    task_id='tableCheck_%s' % (table05),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pub_user_first_data_df", "dwd_sa_mkt_member_invitation_df", "dwd_sa_mkt_member_invite_task_log_di",
           "dwd_mkt_member_coupon_df", "dwd_sa_mkt_call_task_item_info_df", "dwd_sa_trd_mall_order_df",
           "dwd_sa_trd_mall_member_sub_df", "dwd_sas_agt_member_hq_permission_df",
           "dwd_sas_trd_member_hq_permission_log_di"],
    retries=30,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task05 = BashOperator(
    task_id=table05,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table05}.sh" + " {{ ds }} " + curr_env
)

load_task05 = BashOperator(
    task_id='LOAD_%s' % (table05),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table05}.sh" + " {{ ds }} " + curr_env
)

start >> check_task05 >> spark_task05 >> mid

# =======================================================================================================================
table06 = "ads_sa_user_profile_app_attribute_di"

check_task06 = TableCheckOperator(
    task_id='tableCheck_%s' % (table06),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_user_info_df", "dwd_sas_trd_sensors_event_data_di"],
    retries=40,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task06 = BashOperator(
    task_id=table06,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=5400),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table06}.sh" + " {{ ds }} " + curr_env
)

load_task06 = BashOperator(
    task_id='LOAD_%s' % (table06),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table06}.sh" + " {{ ds }} " + curr_env
)

start >> check_task06 >> spark_task06 >> load_task06

# =======================================================================================================================
table07 = "ads_sa_user_profile_income_information_df"

check_task07 = TableCheckOperator(
    task_id='tableCheck_%s' % (table07),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_user_info_df", "dws_sas_trd_client_trade_success_detail_di", "dws_sas_trd_client_fund_jour_di"
        , "dws_sas_ast_client_penalty_inf_di", "dim_sa_pub_settle_exchange_rate_df"],
    retries=30,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task07 = BashOperator(
    task_id=table07,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table07}.sh" + " {{ ds }} " + curr_env
)

load_task07 = BashOperator(
    task_id='LOAD_%s' % (table07),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table07}.sh" + " {{ ds }} " + curr_env
)

start >> check_task07 >> spark_task07 >> mid

# =======================================================================================================================
table08 = "ads_sa_user_profile_business_event_di"

check_task08 = TableCheckOperator(
    task_id='tableCheck_%s' % (table08),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_trd_client_asset_jour_inf_di",
           "ads_sa_user_profile_trade_success_detail_di"],
    retries=30,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

load_task08 = BashOperator(
    task_id='LOAD_%s' % (table08),
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=5400),
    priority_weight=int(10),
    bash_command=f" sh {userprofile_script_dir}/{table08}.sh" + " {{ ds }} " + curr_env
)

sync_task08 = BashOperator(
    task_id='SYNC-SR_%s' % (table08),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table08}.sh" + " {{ ds }} " + curr_env
)

sync_task08_all = BashOperator(
    task_id='SYNC-SR_ALL_%s' % (table08),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/ads_sa_user_profile_business_event_df.sh" + " {{ ds }} " + curr_env
)


start >> check_task08 >> load_task08 >> sync_task08 >> sync_task08_all >> mid

# =======================================================================================================================
table09 = "ads_sa_user_profile_tracking_event_di"

check_task09 = TableCheckOperator(
    task_id='tableCheck_%s' % (table09),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_sensors_event_data_di"],
    retries=40,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

load_task09 = BashOperator(
    task_id='LOAD_%s' % (table09),
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {userprofile_script_dir}/{table09}.sh" + " {{ ds }} " + curr_env
)

sync_task09 = BashOperator(
    task_id='SYNC-SR_%s' % (table09),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table09}.sh" + " {{ ds }} " + curr_env
)

start >> check_task09 >> load_task09 >> sync_task09 >> sync_load_finish
# =======================================================================================================================
table10 = "ads_sa_user_profile_trade_success_detail_di"

check_task10 = TableCheckOperator(
    task_id='tableCheck_%s' % (table10),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_settle_exchange_rate_df", "dws_sas_trd_client_trade_success_detail_di"],
    retries=30,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task10 = BashOperator(
    task_id=table10,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table10}.sh" + " {{ ds }} " + curr_env
)
load_task10 = BashOperator(
    task_id='LOAD_%s' % (table10),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table10}.sh" + " {{ ds }} " + curr_env
)

time_sensor_0700 = TimeSensor(
    task_id='time_sensor_0700',
    target_time=time_(hour=7, minute=00),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

check_task11 = TableCheckOperator(
    task_id='tableCheck_SYNC-SR_ads_gl_common_data_finish_result',
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_ads_gl_common_data_finish_result"],
    retries=10,
    retry_delay=timedelta(minutes=5),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

# 更新人群
portrait_update_crowd_task = SimpleHttpOperator(
    task_id='portrait_update_crowd_task',
    method='POST',  # 或 'GET' 根据你的需求
    http_conn_id='portrait_crowd',  # 需要在Airflow中配置相应的连接
    endpoint='/portrait/openapi/crowdpack/updateCrowd',  # 替换为实际的API端点
    data='{"crowdPackId": 73,"memberId":1,"appKey":"PORTRAIT","code":"'+ portrait_code +'"}',  # 请求体，根据需要调整
    headers={'Content-Type': 'application/json'},
    retries=3,
    retry_delay=timedelta(minutes=40),
    dag=dag
)

# 刷新缓存
portrait_light_api_cache_refresh_task = SimpleHttpOperator(
    task_id='portrait_light_api_cache_refresh_task',
    method='GET',  # 或 'GET' 根据你的需求
    http_conn_id='light_api',  # 需要在Airflow中配置相应的连接
    endpoint='lightApi/api/cache/471',  # 替换为实际的API端点
    retries=3,
    retry_delay=timedelta(minutes=5),
    dag=dag
)


start >> check_task10 >> spark_task10 >> mid
# ========================================================================================
mid >> load_task02 >> load_task03 >> load_task04 >> load_task05 >> load_task07 >> load_task10 >> load_task06 >> load_task01 >> sync_load_finish >> portrait_update_crowd_task >> portrait_light_api_cache_refresh_task >> end
start >> time_sensor_0700 >> check_task11 >> end

if __name__ == '__main__':
    dag.cli()
