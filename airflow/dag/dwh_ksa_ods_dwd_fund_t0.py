from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
import os
from utils.callback import success_callback

# 需修改变量-start
sqoop_script_dir = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
sync_type = Variable.get("sync_type")

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
# 需修改变量-end

# 昨天 00:00 开始执行
default_args = {
    'owner': 'airflow',
    'depends_on_past': True,
    'start_date': datetime(2020, 1, 1),
    'retries': 5,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
}
dag = DAG(
    'DWH-KSA-ODS-DWD-FUND-T0',
    default_args=default_args,
    schedule_interval="30 17 * * *",
    concurrency=10,
)

fund_settle_check_t0 = ExternalTaskSensor(
    task_id='fund_settle_check_t0',
    external_dag_id='DWH-KSA-SETTLE-BIT-T0',
    external_task_id='checkFundSettleT0',
    execution_delta=timedelta(minutes=3),
    timeout=600,
    allowed_states=['success', 'skipped'],
    mode='reschedule',
    retries=150,
    check_existence=True,
    dag=dag
)

start = DummyOperator(
    task_id='start',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

conf_check = {
    'ods_ksa_ows_fund_calendar_df': {'table': 'dwd_sas_pub_fund_calendar_df', 'weight': '10'}
    # ==============================INSERT-FLAG==============================#
    ,'ods_ksa_ows_statement_holding_info_di':{'table':'dwd_sas_trd_statement_holding_info_di','weight':'10'}
    ,'ods_ksa_ows_statement_shares_info_di':{'table':'dwd_sas_trd_statement_shares_info_di','weight':'10'}
    ,'ods_ksa_ows_statement_base_info_di':{'table':'dwd_sas_trd_statement_base_info_di','weight':'10'}
    ,'ods_ksa_ows_statement_trade_info_di':{'table':'dwd_sas_trd_statement_trade_info_di','weight':'10'}

}

for first_table in conf_check.keys():
    # 拼接_t0
    first_task_id = first_table + '_t0'
    second_table = conf_check.get(first_table)['table']
    second_task_id = second_table + '_t0'
    priority_weight = conf_check.get(first_table)['weight']

    first_task = BashOperator(
        task_id=first_task_id,
        dag=dag,
        priority_weight=int(priority_weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {sqoop_script_dir}/{first_table}.sh" + " {{ next_ds }} " + f" {curr_env} {sync_type}"
    )

    second_task = BashOperator(
        task_id=second_task_id,
        dag=dag,
        priority_weight=int(priority_weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {dwd_script_dir}/{second_table}.sh " + "{{ next_ds }} " + f" {curr_env} {sync_type}"
    )
    start >> fund_settle_check_t0 >> first_task >> second_task >> end

if __name__ == "__main__":
    dag.cli()
