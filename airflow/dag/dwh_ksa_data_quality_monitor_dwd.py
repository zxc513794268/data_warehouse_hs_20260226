from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
from airflow.sensors.time_sensor import TimeSensor
from datetime import datetime, timedelta, time as time_
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
template_dir = Variable.get("template_dir")
curr_env = Variable.get("curr_env")  # 当前环境
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 3,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-DATA-QUALITY-MONITOR-DWD',
    default_args=default_args,
    schedule_interval="20 00 * * *",
    concurrency=4,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)
end = DummyOperator(
    task_id='end',
    dag=dag
)

table_dict = {
    'dwd_sas_trd_trade_view_for_app_di': {'priority': 10},
    'dwd_sas_trd_market_visit_log_di': {'priority': 10},
    'dwd_sa_appsflyer_in_app_events_report_di': {'priority': 10},
    'dwd_sas_trd_sensors_event_data_di': {'priority': 10},
    'dwd_sas_var_hq_minutes_120_data_di': {'priority': 10},
    'dwd_sas_var_hq_minutes_30_data_di': {'priority': 10},
    'dwd_sas_var_us_hq_minutes_120_data_di': {'priority': 10},
    'dwd_sas_var_us_hq_minutes_30_data_di': {'priority': 10},
    'dwd_sas_var_us_hq_ptrade_minutes_120_data_di': {'priority': 10},
    'dwd_sas_var_us_hq_ptrade_minutes_30_data_di': {'priority': 10},
    'dwd_sa_ad_report_daily_tiktok_di': {'priority': 10},
    'dwd_sa_ad_report_daily_di': {'priority': 10},
    'dwd_sa_ad_report_daily_snapchat_di': {'priority': 10},
    'dwd_sa_ad_report_daily_moloco_di': {'priority': 10},
    'dwd_sa_ad_report_daily_facebook_di': {'priority': 10},
}

ad_table = ['dwd_sa_ad_report_daily_tiktok_di','dwd_sa_ad_report_daily_di','dwd_sa_ad_report_daily_snapchat_di','dwd_sa_ad_report_daily_moloco_di','dwd_sa_ad_report_daily_facebook_di']

time_sensor_0740 = TimeSensor(
    task_id='time_sensor_0740',
    target_time=time_(hour=7, minute=40),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

time_sensor_0640 = TimeSensor(
    task_id='time_sensor_0640',
    target_time=time_(hour=6, minute=40),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

for table, conf in table_dict.items():
    priority = conf['priority']

    check_task = TableCheckOperator(
        task_id='tableCheck_monitor_%s' % (table),
        conn_id='airflow_db',
        database_type='mysql',
        table=[table, 'dim_sa_pub_trade_date_df'] if table not in ad_table else [table],
        retries=100,
        retry_delay=timedelta(minutes=3),
        #   ding=[Developer.Seven.value],
        ding_on_retry=False,
        ding_on_failure=True,
        dag=dag
    )
    monitor_table = table
    monitor_task_id = f'monitor_{table}'
    #  ds、next_ds只有在执行时才能获取到，此处方便引用
    instance_date = "{{ ds }}"
    data_date = "{{ ds }}"
    monitor_task = BashOperator(
        task_id=monitor_task_id,
        dag=dag,
        #       ding=[Developer.Seven.value],
        execution_timeout=timedelta(seconds=3000),
        priority_weight=int(priority),
        bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {monitor_table} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id={monitor_task_id}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
    )
    if table in ('dwd_sas_var_us_hq_minutes_120_data_di','dwd_sas_var_us_hq_minutes_30_data_di','dwd_sas_var_us_hq_ptrade_minutes_120_data_di','dwd_sas_var_us_hq_ptrade_minutes_30_data_di'):
        start>> time_sensor_0740 >> check_task >> monitor_task >> end
    elif table in ('dwd_sa_ad_report_daily_tiktok_di','dwd_sa_ad_report_daily_di','dwd_sa_ad_report_daily_snapchat_di','dwd_sa_ad_report_daily_moloco_di','dwd_sa_ad_report_daily_facebook_di'):
        start>> time_sensor_0640 >> check_task >> monitor_task >> end
    else:
        start >> check_task >> monitor_task >> end

if __name__ == '__main__':
    dag.cli()
