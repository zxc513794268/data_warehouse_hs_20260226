from airflow import DAG
from datetime import datetime, timedelta, time as time_
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.sensors.time_sensor import TimeSensor
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
from airflow.exceptions import AirflowException
from utils.developer import Developer
from utils.phone_bot import call_up
import os
from airflow.operators.python_operator import ShortCircuitOperator
from utils.schedule import check_trade_status, check_first_settle_status, check_schedule_day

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
    'DWH-KSA-ADS-APPSFLYER',
    default_args=default_args,
    schedule_interval="10 00 * * *",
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
    insert_sql = "insert into sahm_ads.ads_task_finish_result_df(init_date,task_name,finish_status) values('%s','%s',1)" % (
        init_date, task_name)
    print(insert_sql)
    with MySqlHook(mysql_conn_id='starrocks_ro').get_cursor() as cursor:
        cursor.execute(insert_sql)
    print("task finish Flag Insert Successfully!")


# 20251117 新增 每月2号执行1号的ADS广告数据回刷任务的调度
per_mon_1 = ShortCircuitOperator(
    dag=dag,
    task_id='per_mon_1',
    python_callable=check_schedule_day,
    op_kwargs={
        'date': '{{ ds }}',
        'period': 'month',
        'days': [1]
    }
)


table01 = "ads_sa_appsflyer_in_app_events_report_di"
check_table01 = TableCheckOperator(
    task_id='tableCheck_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sa_appsflyer_in_app_events_report_di"],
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


start >> check_table01 >> table01_task >> end

# ========================================================================================
table02 = "ads_sa_crm_ad_channel_member_data_di"
table02_bk="ads_sa_crm_ad_channel_member_data_di_real_backup"
table02_task = BashOperator(
    task_id=table02,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table02}.sh" + " {{ ds }} " + curr_env
)
check_table02 = TableCheckOperator(
    task_id='tableCheck_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=["ads_sa_appsflyer_in_app_events_report_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
sync_task02 = BashOperator(
    task_id='SYNC-SR_%s' % (table02),
    dag=dag,
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table02}.sh" + " {{ ds }} " + curr_env
)
# sync_task02_bk = BashOperator(
#     task_id='SYNC-SR_%s' % (table02_bk),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3600),
#     bash_command=f" sh {sr_script_dir}/table/{table02_bk}.sh" + " {{ ds }} " + curr_env
# )

# start >> check_table02 >> table02_task >> sync_task02 >> sync_task02_bk >> end
start >> check_table02 >> table02_task >> sync_task02 >> end

# ========================================================================================
table03 = "ads_sa_ad_report_daily_tiktok_df"

check_task03 = TableCheckOperator(
    task_id='tableCheck_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_chn_appsflyer_refine_data_matched_di",
           "dwd_sa_ad_report_daily_tiktok_di"],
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

spark_task03 = BashOperator(
    task_id=table03,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table03}.sh" + " {{ ds }} " + curr_env
)

sync_task03 = BashOperator(
    task_id='SYNC-SR_%s' % (table03),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table03}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> check_task03 >> spark_task03 >> sync_task03 >> end

# ========================================================================================
table04 = "ads_sa_ad_report_daily_snapchat_df"

check_task04 = TableCheckOperator(
    task_id='tableCheck_%s' % (table04),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_chn_appsflyer_refine_data_matched_di",
           "dwd_sa_ad_report_daily_snapchat_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

# time_sensor_0700 = TimeSensor(
#     task_id='time_sensor_0700',
#     target_time=time_(hour=7, minute=00),
#     poke_interval=60 * 10,
#     mode='reschedule',
#     dag=dag
# )

spark_task04 = BashOperator(
    task_id=table04,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table04}.sh" + " {{ ds }} " + curr_env
)

sync_task04 = BashOperator(
    task_id='SYNC-SR_%s' % (table04),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table04}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> check_task04 >> spark_task04 >> sync_task04 >> end

# ========================================================================================
table05 = "ads_sa_ad_report_daily_facebook_df"

check_task05 = TableCheckOperator(
    task_id='tableCheck_%s' % (table05),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_chn_appsflyer_refine_data_matched_di",
           "dwd_sa_ad_report_daily_facebook_di"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task05 = BashOperator(
    task_id=table05,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table05}.sh" + " {{ ds }} " + curr_env
)

sync_task05 = BashOperator(
    task_id='SYNC-SR_%s' % (table05),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table05}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> check_task05 >> spark_task05 >> sync_task05 >> end

# ========================================================================================
table06 = "ads_sa_ad_report_daily_moloco_df"

check_task06 = TableCheckOperator(
    task_id='tableCheck_%s' % (table06),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_chn_appsflyer_refine_data_matched_di",
           "dwd_sa_ad_report_daily_moloco_di"],
    retries=20,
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
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table06}.sh" + " {{ ds }} " + curr_env
)

sync_task06 = BashOperator(
    task_id='SYNC-SR_%s' % (table06),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table06}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> check_task06 >> spark_task06 >> sync_task06 >> end

# ========================================================================================
table07 = "ads_sa_ad_report_daily_moloco_rerun_monthly_df"
table07_origin = "ads_sa_ad_report_daily_moloco_df"

check_task07 = TableCheckOperator(
    task_id='tableCheck_%s' % (table07),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_ads_sa_ad_report_daily_moloco_df"],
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
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table07}.sh" + " {{ ds }} " + curr_env
)

sync_task07 = BashOperator(
    task_id='SYNC-SR_%s' % (table07),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table07_origin}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> per_mon_1 >> check_task07 >> spark_task07 >> sync_task07 >> end

# ========================================================================================
table08 = "ads_sa_ad_report_daily_facebook_rerun_monthly_df"
table08_origin = "ads_sa_ad_report_daily_facebook_df"

check_task08 = TableCheckOperator(
    task_id='tableCheck_%s' % (table08),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_ads_sa_ad_report_daily_facebook_df"],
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
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table08}.sh" + " {{ ds }} " + curr_env
)

sync_task08 = BashOperator(
    task_id='SYNC-SR_%s' % (table08),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table08_origin}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> per_mon_1 >> check_task08 >> spark_task08 >> sync_task08 >> end

# ========================================================================================
table09 = "ads_sa_ad_report_daily_tiktok_rerun_monthly_df"
table09_origin = "ads_sa_ad_report_daily_tiktok_df"

check_task09 = TableCheckOperator(
    task_id='tableCheck_%s' % (table09),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_ads_sa_ad_report_daily_tiktok_df"],
    retries=20,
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
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table09}.sh" + " {{ ds }} " + curr_env
)

sync_task09 = BashOperator(
    task_id='SYNC-SR_%s' % (table09),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table09_origin}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> per_mon_1 >> check_task09 >> spark_task09 >> sync_task09 >> end

# ========================================================================================
table10 = "ads_sa_ad_report_daily_snapchat_rerun_monthly_df"
table10_origin = "ads_sa_ad_report_daily_snapchat_df"

check_task10 = TableCheckOperator(
    task_id='tableCheck_%s' % (table10),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_ads_sa_ad_report_daily_snapchat_df"],
    retries=20,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

spark_task10 = BashOperator(
    task_id=table10,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table10}.sh" + " {{ ds }} " + curr_env
)

sync_task10 = BashOperator(
    task_id='SYNC-SR_%s' % (table10),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table10_origin}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> per_mon_1 >> check_task10 >> spark_task10 >> sync_task10 >> end

# ========================================================================================
table11 = "ads_sa_ad_report_daily_rerun_monthly_df"
table11_origin = "ads_sa_ad_report_daily_df"

check_task11 = TableCheckOperator(
    task_id='tableCheck_%s' % (table11),
    conn_id='airflow_db',
    database_type='mysql',
    table=["SYNC-SR_ads_sa_ad_report_daily_df"],
    retries=20,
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
    execution_timeout=timedelta(seconds=3500),
    priority_weight=int(20),
    bash_command=f" sh {ads_script_dir}/{table11}.sh" + " {{ ds }} " + curr_env
)

sync_task11 = BashOperator(
    task_id='SYNC-SR_%s' % (table11),
    dag=dag,
    #         ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3600),
    bash_command=f" sh {sr_script_dir}/table/{table11_origin}.sh" + " {{ ds }} " + curr_env
)

start >> time_sensor_0700 >> per_mon_1 >> check_task11 >> spark_task11 >> sync_task11 >> end

# ========================================================================================




if __name__ == '__main__':
    dag.cli()
