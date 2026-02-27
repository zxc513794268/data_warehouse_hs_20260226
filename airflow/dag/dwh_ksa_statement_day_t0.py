from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.checkmark import TableCheckOperator
from airflow.operators.datacheck import DataCheckOperator
from utils.callback import success_callback
from utils.developer import Developer,FeishuGroup
from utils.phone_bot import call_up
from airflow.hooks.hive_hooks import HiveServer2Hook
from airflow.hooks.mysql_hook import MySqlHook
from airflow.operators.python_operator import PythonOperator
from airflow.operators.python_operator import BranchPythonOperator
import random
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 5,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'on_success_callback': success_callback,
    'on_failure_callback': call_up,
    'params': {"phone_num": Developer.Byron.value},
    #   'execution_timeout':timedelta(seconds=10),
    'ding': ['13670292643'],
}

dag = DAG(
    'DWH-KSA-STATEMENT-DAY-T0',
    default_args=default_args,
    schedule_interval="00 19 * * *",
    concurrency=8,
)


def insertStatementFlagT0(**kwargs):
    execute_date = kwargs.get('next_ds')
    query_sql = f""" SELECT '{execute_date}' as init_date,
           statement_date,
           statement_type,
           1 as statement_finish,
           1 as is_statement_date,
           count(capital_account) as statement_count ,
           count(case when statement_send=1 then capital_account end) as send_count
    FROM sahm_ads.ads_sa_settlement_account_base_info_di 
    where ds='{execute_date}' 
    and member_id is not null
    group by  statement_date,statement_type
    """
    print(query_sql)
    hive_hook = HiveServer2Hook(hiveserver2_conn_id='hive_server_ro')
    result = hive_hook.get_results(query_sql)
    insert_data = result['data'][0]
    insert_sql = "INSERT INTO ads_statement_data_result(init_date, statement_date, statement_type, statement_finish, is_statement_date, statement_count,send_count)VALUES('%s','%s',%s,%s,%s,%s,%s)" % (
        insert_data[0], insert_data[1], insert_data[2], insert_data[3], insert_data[4], insert_data[5],insert_data[6])
    print(insert_sql)
    mysql_hook = MySqlHook(mysql_conn_id='starrocks_ro')
    mysql_hook.run(insert_sql)
    print("Flag Insert Successfully!")


def checkStatementDayT0(**kwargs):
    execute_date = kwargs.get('next_ds')
    biz_day_sql = f"""
    select  (cast(sa_trade_status as int)+cast(sa_settle_status as int)+cast(us_settle_status as int)+cast(us_trade_status as int)+cast(fund_trade_status as int)) as re 
    from sahm_dim.dim_sa_pub_trade_date_df where trade_date='{execute_date}' """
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


start = DummyOperator(
    task_id='start',
    dag=dag
)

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
mid = DummyOperator(
    task_id='mid',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

# StatementFlagT0 = PythonOperator(
#     task_id='StatementFlagT0',
#     dag=dag,
#     provide_context=True,
#     python_callable=insertStatementFlagT0,
#
# )

StatementFlagT0 = BashOperator(
    task_id='StatementFlagT0',
    dag=dag,
    priority_weight=int(10),
    bash_command = f" sh {sr_script_dir}/table/ads_statement_data_result_di.sh" + " {{ next_ds }} " + curr_env
)

data_check = DataCheckOperator(
    task_id=f'data_check_settlement_day',
    conn_id='airflow_db',
    database_type='mysql',
    dag_table_dict={
        'DWH-KSA-STATEMENT-DAY': ['ads_sa_settlement_account_base_info_di', 'ads_sa_settlement_trade_all_di']
    },
    data_date_type="T0",
    retries=1,
    retry_delay=timedelta(minutes=3),
    group_name=FeishuGroup.GROUP_INVOICE_SETTLEMENT.value,
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

start >> checkStatementDayT0
checkStatementDayT0 >> dummy
checkStatementDayT0 >> skip

mid >> StatementFlagT0 >> end

#####################################2023-03-13 12:02:08##################################
table2 = "ads_sa_settlement_account_base_info_di"
task2 = f"{table2}_t0"
check_task2 = TableCheckOperator(
    task_id='tableCheck_%s' % (task2),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_account_base_info_di_t0", "dws_sas_pty_user_info_df_t0"
        , "ads_sa_settlement_trade_all_di_t0", "dim_sa_pub_trade_date_df_t0"
        ,"dwd_sas_trd_statement_base_info_di_t0","dwd_sas_acc_asset_account_df_t0"
        ,"dwd_sas_pty_customer_identity_info_df_t0"],
    retries=50,
    dag=dag
)

spark_task2 = BashOperator(
    task_id=task2,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table2}.sh" + " {{ next_ds }} " + curr_env
)

sr_sync_task2 = BashOperator(
    task_id='SYNC-SR_%s' % (task2),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table2}.sh" + " {{ next_ds }} " + curr_env
)

check_monitor_task2 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (task2),
    conn_id='airflow_db',
    database_type='mysql',
    table=["monitor_ads_sa_settlement_account_base_info_di_t0"],
    retries=50,
    dag=dag
)
dummy >> check_task2 >> spark_task2 >> check_monitor_task2 >> data_check >> sr_sync_task2 >>  mid

#####################################2023-03-13 15:56:15##################################
table9 = "ads_sa_settlement_trade_all_di"
task9 = f"{table9}_t0"
check_task9 = TableCheckOperator(
    task_id='tableCheck_%s' % (task9),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_settlement_trade_detail_di_t0","dws_sas_trd_client_trade_success_detail_di_t0"
        , "dim_sa_pub_settle_exchange_rate_df_t0","dim_sa_pub_trade_date_df_t0"
        , "dwd_sas_trd_statement_trade_info_di_t0","dwd_sas_trd_statement_base_info_di_t0"
        , "dwd_sas_trd_money_account_balance_log_di_t0","dws_sas_pty_user_info_df_t0"
        , "dws_sas_trd_client_success_entrust_di_t0"],
    retries=50,
    dag=dag
)

spark_task9 = BashOperator(
    task_id=task9,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table9}.sh" + " {{ next_ds }} " + curr_env
)

bash_command = f" sh {sr_script_dir}/table/{table9}.sh" + " {{ next_ds }} " + curr_env
sr_sync_task9 = BashOperator(
    task_id='SYNC-SR_%s' % (task9),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table9}.sh" + " {{ next_ds }} " + curr_env
)

check_monitor_task9 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (task9),
    conn_id='airflow_db',
    database_type='mysql',
    table=["monitor_ads_sa_settlement_trade_all_di_t0"],
    retries=50,
    dag=dag
)

dummy >> check_task9 >> spark_task9 >> check_monitor_task9 >> data_check >> sr_sync_task9 >>  mid
