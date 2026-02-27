from airflow import DAG
from datetime import datetime, timedelta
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
instance_date = "{{ ds }}"
data_date = "{{ ds }}"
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
    dag_id='DWH-KSA-DATA-QUALITY-MONITOR-ADS-SR',
    default_args=default_args,
    schedule_interval="00 04 * * *",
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
    'ads_sa_bss_report_cash_balance_summary_di':{
        'priority': 10
        ,'dependencies':['SYNC-SR_ads_sa_bss_report_cash_balance_summary_di','SYNC-SR_ads_sa_bss_report_transaction_enquiry_di','SYNC-SR_ads_sa_bss_report_option_transaction_di']
    }
    ,'ads_sa_data_client_channel_detail_huoke_di':{
        'priority': 10
    },'ads_sa_crm_ad_channel_member_data_di':{
        'priority': 10
        ,"dependencies":["SYNC-SR_ads_sa_crm_ad_channel_member_data_di"]
    }

}

for table, conf in table_dict.items():
    priority = conf.get('priority', 10)
    dependencies = conf.get('dependencies', ["SYNC-SR_" + table])

    check_task = TableCheckOperator(
        task_id='tableCheck_monitor_sr_%s' % (table),
        conn_id='airflow_db',
        database_type='mysql',
        table=list(dependencies),
        retries=100,
        retry_delay=timedelta(minutes=3),
        #   ding=[Developer.Seven.value],
        ding_on_retry=False,
        ding_on_failure=True,
        dag=dag
    )
    monitor_table = table
    monitor_task_id = f'monitor_sr_{table}'
    #  ds、next_ds只有在执行时才能获取到，此处方便引用
    instance_date = "{{ ds }}"
    data_date = "{{ ds }}"
    monitor_task = BashOperator(
        task_id=monitor_task_id,
        dag=dag,
        #       ding=[Developer.Seven.value],
        execution_timeout=timedelta(seconds=3000),
        priority_weight=int(priority),
        bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {monitor_table} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#db_type=starrocks#monitor_task_id={monitor_task_id}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
    )

    start >> check_task >> monitor_task >> end
# ======================================================================================================================

table03 = "ads_sa_ad_report_daily_snapchat_df"

check_task03 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=[f'SYNC-SR_{table03}'],
    retries=100,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
#  ds、next_ds只有在执行时才能获取到，此处方便引用
monitor_task03 = BashOperator(
    task_id=f"monitor_{table03}",
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(20),
    bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table03} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table03}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
)

time_sensor_0730 = TimeSensor(
    task_id='time_sensor_0730',
    target_time=time_(hour=7, minute=30),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

start >> time_sensor_0730 >> check_task03 >> monitor_task03 >> end
# ======================================================================================================================

table04 = "ads_sa_ad_report_daily_facebook_df"

check_task04 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (table04),
    conn_id='airflow_db',
    database_type='mysql',
    table=[f'SYNC-SR_{table04}'],
    retries=100,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
#  ds、next_ds只有在执行时才能获取到，此处方便引用
monitor_task04 = BashOperator(
    task_id=f"monitor_{table04}",
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(20),
    bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table04} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table04}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
)

start >> time_sensor_0730 >> check_task04 >> monitor_task04 >> end
# ======================================================================================================================

table05 = "ads_sa_ad_report_daily_moloco_df"

check_task05 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (table05),
    conn_id='airflow_db',
    database_type='mysql',
    table=[f'SYNC-SR_{table05}'],
    retries=100,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
#  ds、next_ds只有在执行时才能获取到，此处方便引用
monitor_task05 = BashOperator(
    task_id=f"monitor_{table05}",
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(20),
    bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table05} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table05}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
)

start >> time_sensor_0730 >> check_task05 >> monitor_task05 >> end
# ======================================================================================================================

if __name__ == '__main__':
    dag.cli()
