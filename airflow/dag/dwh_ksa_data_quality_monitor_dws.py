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
    'DWH-KSA-DATA-QUALITY-MONITOR-DWS',
    default_args=default_args,
    schedule_interval="35 00 * * *",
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
    'dws_sas_ast_client_fund_inf_di': {'priority': 10}
    , 'dws_sas_ast_client_asset_inf_di': {'priority': 10}
    , 'dws_sas_ast_client_penalty_inf_di': {'priority': 10}
    , 'dws_sas_ast_client_stock_inf_di': {'priority': 10}
    , 'dws_sas_pub_user_first_data_df': {'priority': 10}
    , 'dws_sas_trd_client_asset_jour_inf_di': {'priority': 10}
    , 'dws_sas_trd_client_branch_stockjour_di': {'priority': 10}
    , 'dws_sas_trd_client_equity_action_di': {'priority': 10}
    , 'dws_sas_trd_client_fund_jour_di': {'priority': 10}
    , 'dws_sas_trd_client_stock_jour_di': {'priority': 10}
    , 'dws_sas_trd_client_success_entrust_di': {'priority': 10}
    , 'dws_sas_trd_client_trade_success_detail_di': {'priority': 10}
    , 'dws_sas_trd_member_login_log_di': {'priority': 10}
    , 'dws_sas_trd_settlement_trade_detail_di': {'priority': 10}
    , 'dws_sas_var_stock_price_inf_di': {'priority': 10}
    , 'dws_sas_pty_user_info_df': {'priority': 10}
    , 'dws_sas_pty_account_apply_info_df': {'priority': 10}
    , 'dws_sas_ast_trade_cost_detail_di': {'priority': 10}
    , 'dws_sas_pty_account_base_info_di': {'priority': 10}
}
for table, conf in table_dict.items():
    priority = conf['priority']

    check_task = TableCheckOperator(
        task_id='tableCheck_monitor_%s' % (table),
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

    start >> check_task >> monitor_task >> end

if __name__ == '__main__':
    dag.cli()
