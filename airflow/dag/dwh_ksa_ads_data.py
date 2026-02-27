from airflow import DAG
from datetime import datetime, timedelta, time as time_
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.time_sensor import TimeSensor
from utils.developer import Developer
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
from airflow.exceptions import AirflowException
import random, time

# from datahub_provider.lineage.datahub import DatahubLineageBackend
import random
import os
from utils.developer import Developer,FeishuGroup
from airflow.operators.datacheck import DataCheckOperator

os.environ['airflow_home'] = Variable.get("airflow_home")
# 需修改变量-start
from utils.callback import success_callback
from airflow.operators.checkmark import TableCheckOperator

curr_env = Variable.get("curr_env")  # 当前环境
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")

# 需修改变量-end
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
    'DWH-KSA-ADS-DATA',
    default_args=default_args,
    schedule_interval="40 00 * * *",
    concurrency=8,
)
def ManualRefresh(SR_DB, SR_TB, **kwargs):
    insert_sql = "REFRESH MATERIALIZED VIEW %s.%s" % (SR_DB, SR_TB)
    print(insert_sql)
    with MySqlHook(mysql_conn_id='starrocks_ro').get_cursor() as cursor:
        cursor.execute(insert_sql)
        result = cursor.fetchall()
    result = result[0][0] if result else ['FAILED']
    print("异步视图执行query_id:"+result)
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
            print("异步任务执行状态:"+state)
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


start = DummyOperator(
    task_id='start',
    dag=dag
)
end = DummyOperator(
    task_id='end',
    dag=dag
)

table01 = "ads_sa_data_msg_invite_touch_data_di"

check_task01 = TableCheckOperator(
    task_id='tableCheck_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_chn_send_msg_task_di", "dwd_sa_chn_msg_event_log_di", "dwd_sa_chn_sms_message_di",
           "dwd_sa_chn_push_message_di", "dwd_sa_chn_internal_message_di", "dwd_sa_chn_email_message_di",
           "dws_sas_trd_member_login_log_di", "dws_sas_pub_user_first_data_df"],
    retries=30,
    retry_delay=timedelta(minutes=10),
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
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table01}.sh" + " {{ ds }} " + curr_env
)

start >> check_task01 >> spark_task01 >> sync_task01 >> end
######################################################################################################################################
table02 = "ads_sa_data_user_invite_relation_data_di"

check_task02 = TableCheckOperator(
    task_id='tableCheck_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_mkt_member_invitation_df", "dws_sas_pub_user_first_data_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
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
start >> check_task02 >> spark_task02 >> end
######################################################################################################################################
table03 = "ads_sa_data_user_invite_relation_data_agg_di"

check_task03 = TableCheckOperator(
    task_id='tableCheck_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_data_user_invite_relation_data_di"],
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

start >> check_task03 >> spark_task03 >> end
######################################################################################################################################
table04 = "ads_sa_data_user_invite_data_res_di"

check_task04 = TableCheckOperator(
    task_id='tableCheck_%s' % (table04),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_data_user_invite_relation_data_agg_di"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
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

sync_task04 = BashOperator(
    task_id='SYNC-SR_%s' % (table04),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table04}.sh" + " {{ ds }} " + curr_env
)

start >> check_task04 >> spark_task04 >> sync_task04 >> end
######################################################################################################################################
# table05 = "ads_sa_data_user_invite_data_his_di"
#
# check_task05 = TableCheckOperator(
#     task_id='tableCheck_%s' % (table05),
#     conn_id='airflow_db',
#     database_type='mysql',
#     table=["ads_sa_data_user_invite_data_res_di"],
#     retries=40,
#     retry_delay=timedelta(minutes=3),
#     #   ding=[Developer.Seven.value],
#     ding_on_retry=False,
#     ding_on_failure=True,
#     dag=dag
# )
#
# spark_task05 = BashOperator(
#     task_id=table05,
#     dag=dag,
#     #       ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {ads_script_dir}/{table05}.sh" + " {{ ds }} " + curr_env
# )
#
# sync_task05 = BashOperator(
#     task_id='SYNC-SR_%s' % (table05),
#     dag=dag,
#     #         ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3600),
#     bash_command=f" sh {sr_script_dir}/table/{table05}.sh" + " {{ ds }} " + curr_env
# )
#
# start >> check_task05 >> spark_task05 >> sync_task05 >> end
######################################################################################################################################
table06 = "ads_sa_data_user_inviter_log_df"

check_task06 = TableCheckOperator(
    task_id='tableCheck_%s' % (table06),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_data_user_invite_relation_data_agg_di"],
    retries=30,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task06 = BashOperator(
    task_id=table06,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table06}.sh" + " {{ ds }} " + curr_env
)

sync_task06 = BashOperator(
    task_id='SYNC-SR_%s' % (table06),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table06}.sh" + " {{ ds }} " + curr_env
)

start >> check_task06 >> spark_task06 >> sync_task06 >> end
######################################################################################################################################
table07 = "ads_sa_data_client_income_data_di"

check_task07 = TableCheckOperator(
    task_id='tableCheck_%s' % (table07),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_ast_client_penalty_inf_di",
           "dws_sas_trd_client_fund_jour_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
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

sync_task07 = BashOperator(
    task_id='SYNC-SR_%s' % (table07),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table07}.sh" + " {{ ds }} " + curr_env
)

start >> check_task07 >> spark_task07 >> sync_task07 >> end
######################################################################################################################################
table08 = "ads_sa_data_client_trade_detail_data_di"

check_task08 = TableCheckOperator(
    task_id='tableCheck_%s' % (table08),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dim_sa_pub_stock_basic_inf_df","dws_sas_pty_user_info_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task08 = BashOperator(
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
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table08}.sh" + " {{ ds }} " + curr_env
)

start >> check_task08 >> spark_task08 >> sync_task08 >> end

######################################################################################################################################
table15 = "ads_sa_data_stock_attention_rank_di"

check_task15 = TableCheckOperator(
    task_id='tableCheck_%s' % (table15),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_member_optional_stock_di", "dim_sa_pub_stock_basic_inf_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task15 = BashOperator(
    task_id=table15,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table15}.sh" + " {{ ds }} " + curr_env
)

sync_task15 = BashOperator(
    task_id='SYNC-SR_%s' % (table15),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table15}.sh" + " {{ ds }} " + curr_env
)

start >> check_task15 >> spark_task15 >> sync_task15 >> end
######################################################################################################################################
table16 = "ads_sa_data_stock_trade_balance_rank_di"

check_task16 = TableCheckOperator(
    task_id='tableCheck_%s' % (table16),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_trade_date_df", "dws_sas_trd_client_trade_success_detail_di",
           "dim_sa_pub_settle_exchange_rate_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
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
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table16}.sh" + " {{ ds }} " + curr_env
)

start >> check_task16 >> spark_task16 >> sync_task16 >> end


######################################################################################################################################
table18 = "ads_sa_data_client_channel_detail_huoke_di"

check_task18 = TableCheckOperator(
    task_id='tableCheck_%s' % (table18),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pub_user_first_data_df", "dws_sas_trd_client_asset_jour_inf_di",
           "dws_sas_trd_client_success_entrust_di", "dws_sas_pty_user_info_df", "dim_sa_pub_settle_exchange_rate_df",
           "dwd_sas_chn_member_attribution_node_df","dim_sa_pub_trade_date_df"
        , "dim_sa_pub_market_channel_df", "dws_sas_pty_account_base_info_di","dws_sas_trd_client_trade_success_detail_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task18 = BashOperator(
    task_id=table18,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table18}.sh" + " {{ ds }} " + curr_env
)

sync_task18 = BashOperator(
    task_id='SYNC-SR_%s' % (table18),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table18}.sh" + " {{ ds }} " + curr_env
)
start >> check_task18 >> spark_task18 >> sync_task18 >> end
######################################################################################################################################
table19 = "ads_sa_data_stock_trade_balance_rank_wi"

check_task19 = TableCheckOperator(
    task_id='tableCheck_%s' % (table19),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_trade_date_df", "ads_sa_data_stock_trade_balance_rank_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task19 = BashOperator(
    task_id=table19,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table19}.sh" + " {{ ds }} " + curr_env
)

sync_task19 = BashOperator(
    task_id='SYNC-SR_%s' % (table19),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table19}.sh" + " {{ ds }} " + curr_env
)

start >> check_task19 >> spark_task19 >> sync_task19 >> end
######################################################################################################################################
table20 = "ads_sa_data_sensors_active_summary_di"

check_task20 = TableCheckOperator(
    task_id='tableCheck_%s' % (table20),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_sensors_event_data_di"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task20 = BashOperator(
    task_id=table20,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table20}.sh" + " {{ ds }} " + curr_env
)

sync_task20 = BashOperator(
    task_id='SYNC-SR_%s' % (table20),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table20}.sh" + " {{ ds }} " + curr_env
)

start >> check_task20 >> spark_task20 >> sync_task20 >> end
######################################################################################################################################
table21 = "ads_sa_data_first_open_account_deposit_success_data_df"

check_task21 = TableCheckOperator(
    task_id='tableCheck_%s' % (table21),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pub_user_first_data_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task21 = BashOperator(
    task_id=table21,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table21}.sh" + " {{ ds }} " + curr_env
)

sync_task21 = BashOperator(
    task_id='SYNC-SR_%s' % (table21),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table21}.sh" + " {{ ds }} " + curr_env
)

start >> check_task21 >> spark_task21 >> sync_task21 >> end
######################################################################################################################################
table22 = "ads_sa_data_open_account_deposit_detail_df"

check_task22 = TableCheckOperator(
    task_id='tableCheck_%s' % (table22),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_trd_sensors_event_data_di", "dwd_sas_agt_member_money_deposit_df",
           "dwd_sas_acc_account_apply_log_di", "dwd_sas_agt_account_apply_df"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task22 = BashOperator(
    task_id=table22,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table22}.sh" + " {{ ds }} " + curr_env
)

sync_task22 = BashOperator(
    task_id='SYNC-SR_%s' % (table22),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table22}.sh" + " {{ ds }} " + curr_env
)

start >> check_task22 >> spark_task22 >> sync_task22 >> end

######################################################################################################################################
table23 = "ads_sa_data_money_deposit_df"

check_task23 = TableCheckOperator(
    task_id='tableCheck_%s' % (table23),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_agt_member_money_deposit_df", "dim_sa_pub_trade_date_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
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
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table23}.sh" + " {{ ds }} " + curr_env
)

start >> check_task23 >> spark_task23 >> sync_task23 >> end
# ==============================================================================================\
table24 = "mv_ads_member_security_success_entrust"

check_table24 = TableCheckOperator(
    task_id='tableCheck_%s' % (table24),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_settle_exchange_rate_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
table24_task = PythonOperator(
    task_id=table24,
    dag=dag,
    provide_context=True,
    python_callable=ManualRefresh,
    op_kwargs={'SR_DB': 'sahm_ads','SR_TB':table24},

)

start >> check_table24 >> table24_task >> end
# ==============================================================================================\
table25 = "ads_sa_data_core_stat_feishu_di"

check_table25 = TableCheckOperator(
    task_id='tableCheck_%s' % (table25),
    conn_id='airflow_db',
    database_type='mysql',
    table=['SYNC-SR_ads_sa_data_client_income_data_di', 'SYNC-SR_ads_sa_data_client_trade_detail_data_di',
           'SYNC-SR_ads_sa_data_client_channel_detail_huoke_di', 'SYNC-SR_dim_sa_pub_settle_exchange_rate_df',
           'SYNC-SR_ads_sa_data_client_attribution_channel_channel_df', 'SYNC-SR_ads_sa_data_client_huoke_loss_di'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task25 = BashOperator(
    task_id=table25,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table25}.sh" + " {{ ds }} " + curr_env
)

start >> check_table25 >> spark_task25 >> end
######################################################################################################################################
table26 = "ads_sa_data_client_income_data_member_di"

check_task26 = TableCheckOperator(
    task_id='tableCheck_%s' % (table26),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di", "dws_sas_ast_client_penalty_inf_di",
           "dws_sas_trd_client_fund_jour_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task26 = BashOperator(
    task_id=table26,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table26}.sh" + " {{ ds }} " + curr_env
)

sync_task26 = BashOperator(
    task_id='SYNC-SR_%s' % (table26),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table26}.sh" + " {{ ds }} " + curr_env
)

start >> check_task26 >> spark_task26 >> sync_task26 >> end
# ==============================================================================================

table27 = "ads_sa_data_member_invited_activity_data_df"

check_task27 = TableCheckOperator(
    task_id='tableCheck_%s' % (table27),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_mkt_member_invitation_df", "dim_sa_pub_settle_exchange_rate_df",
           "dws_sas_trd_client_asset_jour_inf_di", "dws_sas_pub_user_first_data_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task27 = BashOperator(
    task_id=table27,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table27}.sh" + " {{ ds }} " + curr_env
)

sync_task27 = BashOperator(
    task_id='SYNC-SR_%s' % (table27),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table27}.sh" + " {{ ds }} " + curr_env
)

start >> check_task27 >> spark_task27 >> sync_task27 >> end

# ==============================================================================================


# table28 = "ads_sa_data_member_coupon_detail_df"
#
# check_task28 = TableCheckOperator(
#     task_id='tableCheck_%s' % (table28),
#     conn_id='airflow_db',
#     database_type='mysql',
#     table=["dwd_mkt_member_coupon_df", "dwd_mkt_mission_set_df", "dwd_mkt_stock_card_df", "dwd_mkt_coupon_template_df",
#            "dwd_sa_mkt_coupon_field_i18n_df"],
#     retries=20,
#     retry_delay=timedelta(minutes=3),
#     #   ding=[Developer.Seven.value],
#     ding_on_retry=False,
#     ding_on_failure=True,
#     dag=dag
# )
#
# spark_task28 = BashOperator(
#     task_id=table28,
#     dag=dag,
#     #       ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(20),
#     bash_command=f" sh {ads_script_dir}/{table28}.sh" + " {{ ds }} " + curr_env
# )
#
# sync_task28 = BashOperator(
#     task_id='SYNC-SR_%s' % (table28),
#     dag=dag,
#     #         ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3600),
#     bash_command=f" sh {sr_script_dir}/table/{table28}.sh" + " {{ ds }} " + curr_env
# )
#
# start >> check_task28 >> spark_task28 >> sync_task28 >> end

# ==============================================================================================


table29 = "ads_sas_market_call_feishu_send_di"
time_sensor_0900 = TimeSensor(
    task_id='time_sensor_0900',
    target_time=time_(hour=9, minute=00),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

check_task29 = TableCheckOperator(
    task_id='tableCheck_%s' % (table29),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_dws_sas_trd_client_asset_jour_inf_di", "SYNC-SR_dwd_sa_mkt_call_task_item_info_df"],

    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task29 = BashOperator(
    task_id=table29,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table29}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0900 >> check_task29 >> spark_task29 >> end

# ==============================================================================================

table31 = "ads_sa_data_member_appsflyer_di"

check_task31 = TableCheckOperator(
    task_id='tableCheck_%s' % (table31),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_data_member_appsflyer_di",
           "dwd_sas_pty_member_df"],
    retries=20,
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
    execution_timeout=timedelta(seconds=3100),
    priority_weight=int(20),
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

# ==============================================================================================

table32 = "ads_sa_data_mkt_push_detail_data_di"

check_task32 = TableCheckOperator(
    task_id='tableCheck_%s' % (table32),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_chn_send_msg_task_di", "dwd_sa_chn_email_message_di", "dwd_mkt_email_send_record_di",
           "dwd_sa_chn_sms_message_di", "dwd_sa_chn_msg_sms_send_record_di",
           "dwd_sa_chn_push_message_di", "dwd_mkt_event_msg_conf_df",
           "dwd_sa_chn_message_receipt_di", "dwd_sa_chn_internal_message_di", "dwd_sas_trd_sensors_event_data_di",
           "dwd_sas_trd_member_oper_log_di", "dwd_sa_chn_msg_event_log_di",
           "dws_sas_pub_user_first_data_df", "dws_sas_trd_client_asset_jour_inf_di",
           "dws_sas_trd_client_success_entrust_di"],
    retries=50,
    retry_delay=timedelta(minutes=10),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task32 = BashOperator(
    task_id=table32,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3200),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table32}.sh" + " {{ ds }} " + curr_env
)

sync_task32 = BashOperator(
    task_id='SYNC-SR_%s' % (table32),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table32}.sh" + " {{ ds }} " + curr_env
)

start >> check_task32 >> spark_task32 >> sync_task32 >> end
# ==============================================================================================

# table33 = "ads_sa_data_mkt_msg_send_data_di"
#
# check_task33 = TableCheckOperator(
#     task_id='tableCheck_%s' % (table33),
#     conn_id='airflow_db',
#     database_type='mysql',
#     table=["dwd_sa_chn_msg_event_log_di", "dwd_mkt_event_msg_conf_df", "dwd_sa_chn_send_msg_task_di"],
#     retries=20,
#     retry_delay=timedelta(minutes=3),
#     #   ding=[Developer.Seven.value],
#     ding_on_retry=False,
#     ding_on_failure=True,
#     dag=dag
# )
#
# spark_task33 = BashOperator(
#     task_id=table33,
#     dag=dag,
#     #       ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3300),
#     priority_weight=int(20),
#     bash_command=f" sh {ads_script_dir}/{table33}.sh" + " {{ ds }} " + curr_env
# )
#
# sync_task33 = BashOperator(
#     task_id='SYNC-SR_%s' % (table33),
#     dag=dag,
#     #         ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3600),
#     bash_command=f" sh {sr_script_dir}/table/{table33}.sh" + " {{ ds }} " + curr_env
# )
#
# start >> check_task33 >> spark_task33 >> sync_task33 >> end
# ==============================================================================================


######################################################################################################################################
time_sensor_0530 = TimeSensor(
    task_id='time_sensor_0530',
    target_time=time_(hour=5, minute=30),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)
data_check_channel_sr = DataCheckOperator(
    task_id='dataCheck_monitor_sr_ads_sa_data_client_channel_detail_huoke_di',
    conn_id='airflow_db',
    database_type='mysql',
    dag_db_table_dict={
        'starrocks': {'DWH-KSA-ADS-DATA': ['ads_sa_data_client_channel_detail_huoke_di']}
    },
    data_date_type="T-1",
    group_name=FeishuGroup.GROUP_COMMON.value,
    retries=1,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
table34 = "ads_sa_data_core_fluctuation_feishu_di"
check_table34 = TableCheckOperator(
    task_id='tableCheck_%s' % (table34),
    conn_id='airflow_db',
    database_type='mysql',
    table=['SYNC-SR_ads_sa_data_client_channel_detail_huoke_di', 'SYNC-SR_dim_sa_pub_settle_exchange_rate_df',
           'SYNC-SR_ads_sa_data_client_attribution_channel_channel_df'],
    retries=40,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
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

start >> check_table34 >> time_sensor_0530 >> data_check_channel_sr >> spark_task34 >> end
######################################################################################################################################


table35 = "ads_sa_ad_report_daily_df"

check_task35 = TableCheckOperator(
    task_id='tableCheck_%s' % (table35),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_chn_appsflyer_refine_data_matched_di",
           "dwd_sa_ad_report_daily_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

time_sensor_0700 = TimeSensor(
    task_id='time_sensor_0700',
    target_time=time_(hour=7, minute=00),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

spark_task35 = BashOperator(
    task_id=table35,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table35}.sh" + " {{ ds }} " + curr_env
)

sync_task35 = BashOperator(
    task_id='SYNC-SR_%s' % (table35),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table35}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> check_task35 >> spark_task35 >> sync_task35 >> end

######################################################################################################################################


table36 = "ads_sa_data_member_appsflyer_only_install_df"

check_task36 = TableCheckOperator(
    task_id='tableCheck_%s' % (table36),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_data_member_appsflyer_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task36 = BashOperator(
    task_id=table36,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table36}.sh" + " {{ ds }} " + curr_env
)

sync_task36 = BashOperator(
    task_id='SYNC-SR_%s' % (table36),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=7200),
    bash_command=f" sh {sr_script_dir}/table/{table36}.sh" + " {{ ds }} " + curr_env
)

start >> check_task36 >> spark_task36 >> sync_task36 >> end

######################################################################################################################################

table37 = "ads_sa_data_auth_code_send_usage_di"

check_task37 = TableCheckOperator(
    task_id='tableCheck_%s' % (table37),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_chn_msg_sms_send_record_di","dwd_sa_mkt_sms_auth_code_di",'dwd_mkt_email_send_record_di'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task37 = BashOperator(
    task_id=table37,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table37}.sh" + " {{ ds }} " + curr_env
)

sync_task37 = BashOperator(
    task_id='SYNC-SR_%s' % (table37),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table37}.sh" + " {{ ds }} " + curr_env
)

start >> check_task37 >> spark_task37 >> sync_task37 >> end
######################################################################################################################################

table38 = "ads_sa_data_mail_send_category_type_di"

check_task38 = TableCheckOperator(
    task_id='tableCheck_%s' % (table38),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_mkt_email_send_record_di","dwd_var_msg_biz_type_df",'dwd_sa_chn_send_msg_task_di','dwd_var_msg_biz_category_df'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task38 = BashOperator(
    task_id=table38,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table38}.sh" + " {{ ds }} " + curr_env
)

sync_task38 = BashOperator(
    task_id='SYNC-SR_%s' % (table38),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table38}.sh" + " {{ ds }} " + curr_env
)

start >> check_task38 >> spark_task38 >> sync_task38 >> end
######################################################################################################################################

table39 = "ads_sa_data_mail_send_domain_di"

check_task39 = TableCheckOperator(
    task_id='tableCheck_%s' % (table39),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_mkt_email_send_record_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task39 = BashOperator(
    task_id=table39,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table39}.sh" + " {{ ds }} " + curr_env
)

sync_task39 = BashOperator(
    task_id='SYNC-SR_%s' % (table39),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table39}.sh" + " {{ ds }} " + curr_env
)

start >> check_task39 >> spark_task39 >> sync_task39 >> end
######################################################################################################################################

table40 = "ads_sa_data_sms_send_cost_di"

check_task40 = TableCheckOperator(
    task_id='tableCheck_%s' % (table40),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_chn_msg_sms_send_record_di",'dwd_sa_chn_sms_message_di','dwd_var_msg_biz_type_df','dwd_var_msg_biz_category_df'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task40 = BashOperator(
    task_id=table40,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table40}.sh" + " {{ ds }} " + curr_env
)

sync_task40 = BashOperator(
    task_id='SYNC-SR_%s' % (table40),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table40}.sh" + " {{ ds }} " + curr_env
)

start >> check_task40 >> spark_task40 >> sync_task40 >> end
######################################################################################################################################

table41 = "ads_sa_data_sms_send_quality_di"

check_task41 = TableCheckOperator(
    task_id='tableCheck_%s' % (table41),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_chn_msg_sms_send_record_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task41 = BashOperator(
    task_id=table41,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table41}.sh" + " {{ ds }} " + curr_env
)

sync_task41 = BashOperator(
    task_id='SYNC-SR_%s' % (table41),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table41}.sh" + " {{ ds }} " + curr_env
)

start >> check_task41 >> spark_task41 >> sync_task41 >> end
######################################################################################################################################
######################################################################################################################################

table42 = "ads_sa_data_promotion_fluctuation_feishu_di"
check_table42 = TableCheckOperator(
    task_id='tableCheck_%s' % (table42),
    conn_id='airflow_db',
    database_type='mysql',
    table=['SYNC-SR_ads_sa_data_client_channel_detail_huoke_di', 'SYNC-SR_dim_sa_pub_settle_exchange_rate_df',
           'SYNC-SR_ads_sa_data_client_attribution_channel_channel_df'],
    retries=40,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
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
start >> check_table42 >>time_sensor_0530 >> data_check_channel_sr >> spark_task42 >> end
table43 = "ads_sa_data_member_appsflyer_3type_di"

check_task43 = TableCheckOperator(
    task_id='tableCheck_%s' % (table43),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_appsflyer_in_app_events_report_di", 'dim_sa_chn_appsflyer_refine_data_matched_di'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task43 = BashOperator(
    task_id=table43,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table43}.sh" + " {{ ds }} " + curr_env
)

sync_task43 = BashOperator(
    task_id='SYNC-SR_%s' % (table43),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table43}.sh" + " {{ ds }} " + curr_env
)

start >> check_task43 >> spark_task43 >> sync_task43 >> end

######################################################################################################################################
table44 = "mv_ads_sa_data_xshare_channel_data_df"

check_table44 = TableCheckOperator(
    task_id='tableCheck_%s' % (table44),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_dim_sa_pub_merchant_channel_di","SYNC-SR_dim_sa_pub_market_channel_df"
           ,"SYNC-SR_dws_sas_pub_user_first_data_df","SYNC-SR_ads_sa_data_client_attribution_channel_channel_df"
           ],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
table44_task = PythonOperator(
    task_id=table44,
    dag=dag,
    provide_context=True,
    python_callable=ManualRefresh,
    op_kwargs={'SR_DB': 'sahm_ads', 'SR_TB': table44},

)

start >> check_table44 >> table44_task >> end
# ==============================================================================================\

table45 = "ads_sa_data_mkt_coupon_usage_detail_di"

check_task45 = TableCheckOperator(
    task_id='tableCheck_%s' % (table45),
    conn_id='airflow_db',
    database_type='mysql',
    table=[
        "dim_sa_pub_settle_exchange_rate_df", "dwd_mkt_member_coupon_df", "dwd_mkt_coupon_template_df",
        "dwd_sa_mkt_coupon_field_i18n_df", "dwd_mkt_mission_set_df", "dws_sas_pub_user_first_data_df",
        "dws_sas_trd_client_trade_success_detail_di", "dwd_sa_mkt_order_rebate_record_df",
        "dws_sas_trd_client_success_entrust_di"
    ],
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
    priority_weight=int(20),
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

# ==============================================================================================

table46 = "ads_sa_data_market_channel_mi"

check_task46 = TableCheckOperator(
    task_id='tableCheck_%s' % (table46),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_market_channel_df"],
    retries=20,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task46 = BashOperator(
    task_id=table46,
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(20),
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

# ==============================================================================================
table47 = "ads_sa_data_appsflyer_summary_di"

check_task47 = TableCheckOperator(
    task_id='tableCheck_%s' % (table47),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_data_member_appsflyer_di"],
    retries=20,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task47 = BashOperator(
    task_id=table47,
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(20),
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

# ==============================================================================================

# ==============================================================================================
table48 = "ads_sa_data_client_huoke_loss_di"

check_task48 = TableCheckOperator(
    task_id='tableCheck_%s' % (table48),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_asset_jour_inf_di","dws_sas_ast_client_asset_inf_di","dws_sas_pub_user_first_data_df"],
    retries=20,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task48 = BashOperator(
    task_id=table48,
    dag=dag,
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

# ==============================================================================================
table49 = "ads_sa_data_member_appsflyer_3type_country_df"

check_task49 = TableCheckOperator(
    task_id='tableCheck_%s' % (table49),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_data_member_appsflyer_3type_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task49 = BashOperator(
    task_id=table49,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=4800),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table49}.sh" + " {{ ds }} " + curr_env
)

sync_task49 = BashOperator(
    task_id='SYNC-SR_%s' % (table49),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table49}.sh" + " {{ ds }} " + curr_env
)

start >> check_task49 >> spark_task49 >> sync_task49 >> end
######################################################################################################################################

# ==============================================================================================\
# table50 = "ads_sa_data_core_stat_feishu_di_test"
#
# check_table50 = TableCheckOperator(
#     task_id='tableCheck_%s' % (table50),
#     conn_id='airflow_db',
#     database_type='mysql',
#     table=['SYNC-SR_ads_sa_data_client_income_data_di', 'SYNC-SR_ads_sa_data_client_trade_detail_data_di',
#            'SYNC-SR_ads_sa_data_client_channel_detail_huoke_di', 'SYNC-SR_dim_sa_pub_settle_exchange_rate_df',
#            'SYNC-SR_ads_sa_data_client_attribution_channel_channel_df', 'SYNC-SR_ads_sa_data_client_huoke_loss_di'],
#     retries=20,
#     retry_delay=timedelta(minutes=3),
#     #   ding=[Developer.Wind.value],
#     ding_on_retry=False,
#     ding_on_failure=True,
#     dag=dag
# )
# spark_task50 = BashOperator(
#     task_id=table50,
#     dag=dag,
#     #       ding=[Developer.Seven.value],
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {ads_script_dir}/{table50}.sh" + " {{ ds }} " + curr_env
# )
#
# start >> check_table50 >> spark_task50 >> end
#####################################################################################################################################

# ==============================================================================================\
table51 = "ads_sa_data_core_loss_feishu_di"

check_table51 = TableCheckOperator(
    task_id='tableCheck_%s' % (table51),
    conn_id='airflow_db',
    database_type='mysql',
    table=['SYNC-SR_ads_sa_data_client_huoke_loss_di'],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Wind.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task51 = BashOperator(
    task_id=table51,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table51}.sh" + " {{ ds }} " + curr_env
)

start >> check_table51 >> spark_task51 >> end
######################################################################################################################################

table53 = "ads_sa_data_client_user_churn_event_di"

check_table53 = TableCheckOperator(
    task_id='tableCheck_%s' % (table53),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_mkt_coupon_exchange_record_df","dws_sas_trd_client_success_entrust_di","dws_sas_trd_client_trade_success_detail_di"
    ,"dws_sas_trd_client_asset_jour_inf_di","dws_sas_pty_user_info_df","ads_sa_user_profile_asset_attribute_di"
    ,"dim_sa_pub_settle_exchange_rate_df"
           ],
    retries=20,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task53 = BashOperator(
    task_id=table53,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table53}.sh" + " {{ ds }} " + curr_env
)

sync_task53 = BashOperator(
    task_id='SYNC-SR_%s' % (table53),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table53}.sh" + " {{ ds }} " + curr_env
)

start >> check_table53 >> spark_task53 >> sync_task53 >> end
######################################################################################################################################

if __name__ == '__main__':
    dag.cli()
