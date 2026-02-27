from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.checkmark import TableCheckOperator
from airflow.operators.datacheck import DataCheckOperator
from utils.callback import success_callback
from airflow.operators.dummy_operator import DummyOperator
from utils.developer import Developer
from airflow.operators.python_operator import PythonOperator
from airflow.hooks.mysql_hook import MySqlHook
import os
from utils.trade_bit import checkSettleDayUST0
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator




os.environ['airflow_home'] = Variable.get("airflow_home")
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")
curr_env = Variable.get("curr_env")  # 当前环境
userprofile_script_dir = Variable.get("spark_userprofile_script")

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 10,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    'on_success_callback': success_callback,
}

dag = DAG(
    'DWH-KSA-ADS-USER-PROFILE-T0-US',
    default_args=default_args,
    schedule_interval="45 09 * * *",
    concurrency=8,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)
end = DummyOperator(
    task_id='end',
    dag=dag
)

settle = DummyOperator(
    task_id='settle',
    dag=dag
)
mid = DummyOperator(
    task_id='mid',
    dag=dag
)
skip = DummyOperator(
    task_id='skip',
    dag=dag
)



checkSettleDayUST0 = BranchPythonOperator(
    task_id='checkSettleDayUST0',
    dag=dag,
    provide_context=True,
    python_callable=checkSettleDayUST0
)


# ========================================================================================
table01 = "ads_sa_user_profile_core_behavior_df"
task01 = f"{table01}_t0_us"
check_table01 = TableCheckOperator(
    task_id='tableCheck_%s' % (task01),
    conn_id='airflow_db',
    database_type='mysql',
    #此处只监控美股交易相关及时性处理
    table=["dws_sas_trd_client_success_entrust_di_t0_us","dws_sas_pub_user_first_data_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task01 = BashOperator(
    task_id=task01,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table01}.sh" + " {{ ds }} " + curr_env
)
load_task01 = BashOperator(
    task_id='LOAD_%s' % (task01),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table01}.sh" + " {{ ds }} " + curr_env
)

settle >> check_table01 >> spark_task01 >> mid
# =======================================================================================================================
table03 = "ads_sa_user_profile_transaction_information_df"
task03 = f"{table03}_t0_us"
check_table03 = TableCheckOperator(
    task_id='tableCheck_%s' % (task03),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_client_trade_success_detail_di_t0_us", "dim_sa_pub_settle_exchange_rate_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task03 = BashOperator(
    task_id=task03,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table03}.sh" + " {{ next_ds }} " + curr_env
)
load_task03 = BashOperator(
    task_id='LOAD_%s' % (task03),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table03}.sh" + " {{ ds }} " + curr_env
)

settle >> check_table03 >> spark_task03 >> mid
# =======================================================================================================================
table07 = "ads_sa_user_profile_income_information_df"
task07 = f"{table07}_t0_us"
check_table07 = TableCheckOperator(
    task_id='tableCheck_%s' % (task07),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_user_info_df_t0_us", "dws_sas_trd_client_trade_success_detail_di_t0_us"
        ,"dws_sas_trd_client_fund_jour_di_t0_us"
        ,"dws_sas_ast_client_penalty_inf_di_t0_us","dim_sa_pub_settle_exchange_rate_df_t0_us"],
    retries=50,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
spark_task07 = BashOperator(
    task_id=task07,
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table07}.sh" + " {{ next_ds }} " + curr_env
)
load_task07 = BashOperator(
    task_id='LOAD_%s' % (task07),
    dag=dag,
    # ding=[Developer.aluka.value],
    priority_weight=int(5),
    bash_command=f" sh  {userprofile_script_dir}/{table07}.sh" + " {{ ds }} " + curr_env
)

settle >> check_table07 >> spark_task07 >> mid
mid >> load_task01 >> load_task07 >> load_task03 >> end

start >> checkSettleDayUST0
checkSettleDayUST0 >> settle
checkSettleDayUST0 >> skip
# =======================================================================================================================

if __name__ == "__main__":
    dag.cli()
