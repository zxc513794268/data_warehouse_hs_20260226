from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from airflow.operators.python_operator import BranchPythonOperator
from airflow.hooks.hive_hooks import HiveServer2Hook
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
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
    'DWH-KSA-DATA-QUALITY-MONITOR-STATEMENT-DAY-T0',
    default_args=default_args,
    schedule_interval="10 19 * * *",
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


def checkStatementDayT0(**kwargs):
    execute_date = kwargs.get('next_ds')
    biz_day_sql = f""" select  (cast(sa_trade_status as int)+cast(sa_settle_status as int)+cast(us_settle_status as int)+cast(us_trade_status as int)) as re from sahm_dim.dim_sa_pub_trade_date_df where trade_date='{execute_date}' """
    print(f'trade_day_sql:{biz_day_sql}')
    hook = HiveServer2Hook(hiveserver2_conn_id='hive_server_ro')
    result = hook.get_results(biz_day_sql)
    status = result['data'][0][0]
    if int(status) > 0:
        print("%s 为营业日" % (execute_date))
        return 'dummy'
    else:
        print("%s 不为营业日，跳过" % (execute_date))
        return 'skip'


checkStatementDayT0 = BranchPythonOperator(
    task_id='checkStatementDayT0',
    dag=dag,
    provide_context=True,
    python_callable=checkStatementDayT0
)

dummy = DummyOperator(
    task_id='dummy',
    dag=dag
)

skip = DummyOperator(
    task_id='skip',
    dag=dag
)

start >> checkStatementDayT0
checkStatementDayT0 >> dummy
checkStatementDayT0 >> skip


table_dict = {
    'ads_sa_settlement_account_base_info_di_t0': {'priority': 10}
    , 'ads_sa_settlement_trade_all_di_t0': {'priority': 10}
}

for table, conf in table_dict.items():
    priority = conf['priority']

    check_task = TableCheckOperator(
        task_id=f'tableCheck_monitor_{table}',
        conn_id='airflow_db',
        database_type='mysql',
        table=[table],
        retries=100,
        retry_delay=timedelta(minutes=3),
        #   ding=[Developer.Seven.value],
        ding_on_retry=False,
        ding_on_failure=True,
        dag=dag
    )
    # 去掉后缀_t0
    monitor_table = table.replace('_t0', '')
    monitor_task_id = f'monitor_{table}'
    #  ds、next_ds只有在执行时才能获取到，此处方便引用
    instance_date = "{{ ds }}"
    data_date = "{{ next_ds }}"
    monitor_task = BashOperator(
        task_id=monitor_task_id,
        dag=dag,
        #       ding=[Developer.Seven.value],
        execution_timeout=timedelta(seconds=3000),
        priority_weight=int(priority),
        bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {monitor_table} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id={monitor_task_id}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
    )

    dummy >> check_task >> monitor_task >> end

if __name__ == '__main__':
    dag.cli()
