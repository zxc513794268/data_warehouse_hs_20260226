from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.checkmark import TableCheckOperator
from utils.callback import success_callback
from utils.developer import Developer,FeishuGroup
from airflow.hooks.mysql_hook import MySqlHook
from airflow.operators.python_operator import PythonOperator
from airflow.operators.python_operator import BranchPythonOperator
from airflow.hooks.hive_hooks import HiveServer2Hook
from airflow.operators.datacheck import DataCheckOperator
import random
import os

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
ads_script_dir = Variable.get("ads_script")
sr_script_dir = Variable.get("sr_script")
template_dir = Variable.get("template_dir")
# 执行当前季度结单current quanter
quarter_choose = "cur"
# 获取当前季度最后一天作为SR脚本同步日期
def cur_quarter(ds):
    execute_date = datetime.strptime(ds, '%Y-%m-%d')
    quarter = (execute_date.month+2) // 3
    year = execute_date.year
    last_month = quarter * 3+1
    if last_month > 12:
        last_month = 1
        year += 1
    last_day=datetime(year, last_month, 1).replace(day=1, month=last_month,year=year)- timedelta(days=1)
    cur_quarter_ds = last_day.strftime('%Y-%m-%d')
    return str(cur_quarter_ds)

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2020, 11, 3),
    'retries': 50,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'on_success_callback': success_callback,
    #   'execution_timeout':timedelta(seconds=10),
    'ding': ['13670292643'],
}

dag = DAG(
    'DWH-KSA-STATEMENT-QUANTER-DAILY',
    default_args=default_args,
    schedule_interval="30 04 * * *",
    concurrency=8,
    user_defined_macros={
    "cur_quarter":cur_quarter,
    }
)


def insertStatementFlag(**kwargs):
    execute_date = kwargs.get('ds')
    qurey_sql = f""" SELECT last_day(add_months('{execute_date}',-1)) as init_date,
           statement_date,
           statement_type,
           1 as statement_finish,
           1 as is_statement_date,
           count(capital_account) as statement_count,
           count(case when statement_send=1 then client_id end) as send_count
    FROM sahm_ads.ads_sa_settlement_account_base_info_qi 
    where ds = last_day(add_months('{execute_date}',-1))
    and member_id is not null
    group by  statement_date,statement_type
    """
    print(qurey_sql)
    hive_hook = HiveServer2Hook(hiveserver2_conn_id='hive_server_ro')
    result = hive_hook.get_results(qurey_sql)
    insert_data = result['data'][0]
    insert_sql = "INSERT INTO ads_statement_data_result(init_date, statement_date, statement_type, statement_finish, is_statement_date, statement_count,send_count)VALUES('%s','%s',%s,%s,%s,%s,%s)" % (
    insert_data[0], insert_data[1], insert_data[2], insert_data[3], insert_data[4], insert_data[5],insert_data[6])
    print(insert_sql)
    mysql_hook = MySqlHook(mysql_conn_id='starrocks_ro')
    mysql_hook.run(insert_sql)
    print("Flag Insert Successfully!")



def checkStatementDay(**kwargs):
    execute_date = kwargs.get('ds')
    sql = f"""SELECT min(trade_date) as trade_date,date_sub(trunc('{execute_date}','QUARTER'),1) as pre_quarter_last_date
                FROM sahm_dim.dim_sa_pub_trade_date_df
                WHERE trade_date >= trunc('{execute_date}','QUARTER')
                AND sa_trade_status != 0
        """
    biz_day_sql = f"""
    select  (cast(sa_trade_status as int)+cast(sa_settle_status as int)+cast(us_settle_status as int)+cast(us_trade_status as int)+cast(fund_trade_status as int)) as re 
    from sahm_dim.dim_sa_pub_trade_date_df where trade_date='{execute_date}' """
    print(sql)
    hook = HiveServer2Hook(hiveserver2_conn_id='hive_server_ro')
    result01 = hook.get_results(biz_day_sql)
    status01 = result01['data'][0][0]
    result = hook.get_results(sql)
    quarter_statement_date = result['data'][0][0]
    print("quarter_statement_date:%s" % (quarter_statement_date))
    # 营业日且非季度初第一个沙股交易日
    if int(status01) > 0 and quarter_statement_date < execute_date:
        print("%s 为当前最近一个营业日,执行季结单任务" % (execute_date))
        return 'dummy'
    else:
        print("%s 为上一个季结单生成日期,跳过" % (execute_date))
        return 'skip'




start = DummyOperator(
    task_id='start',
    dag=dag
)

checkStatementDay = BranchPythonOperator(
    task_id='checkStatementDay',
    dag=dag,
    provide_context=True,
    python_callable=checkStatementDay
)

dummy = DummyOperator(
    task_id='dummy',
    dag=dag
)

skip = DummyOperator(
    task_id='skip',
    dag=dag
)
# monitor_end = DummyOperator(
#     task_id='monitor_end',
#     dag=dag
# )
mid = DummyOperator(
    task_id='mid',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

# StatementFlag = PythonOperator(
#     task_id='StatementFlag',
#     dag=dag,
#     provide_context=True,
#     python_callable=insertStatementFlag,
#
# )

# StatementFlag = BashOperator(
#     task_id='StatementFlag',
#     dag=dag,
#     priority_weight=int(10),
#     bash_command = f" sh {sr_script_dir}/table/ads_statement_data_result_qi.sh" + " {{ cur_quarter(ds) }} " + curr_env
# )
# data_check = DataCheckOperator(
#     task_id=f'data_check_settlement_month',
#     conn_id='airflow_db',
#     database_type='mysql',
#     dag_table_dict={
#         'DWH-KSA-STATEMENT-MONTH': ['ads_sa_settlement_account_property_finance_qi'
#             , 'ads_sa_settlement_interest_summary_inf_qi','ads_sa_settlement_trade_all_qi'
#             ,'ads_sa_statement_client_cashmovement_qi','ads_sa_settlement_account_base_info_qi'
#             ,'ads_sa_statement_client_stockmovement_qi','ads_sa_settlement_stock_holding_qi']
#     },
#     retries=1,
#     retry_delay=timedelta(minutes=3),
#     group_name=FeishuGroup.GROUP_COMMON.value,
#     #   ding=[Developer.Seven.value],
#     ding_on_retry=False,
#     ding_on_failure=True,
#     dag=dag
# )
#监控调度传参
data_date="{{ cur_quarter(ds) }}"
instance_date="{{ ds }}"
start >> checkStatementDay
checkStatementDay >> dummy
checkStatementDay >> skip

mid >> end

#####################################2023-03-13 21:35:12##################################
table2 = "ads_sa_settlement_account_base_info_qi"
task2  = f"{table2}_t1"
check_task2 = TableCheckOperator(
    task_id='tableCheck_%s' % (task2),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_account_base_info_di", "dim_sa_pub_trade_date_df", "dws_sas_pty_user_info_df"
           ,"ads_sa_statement_client_cashmovement_qi_t1", "ads_sa_statement_client_stockmovement_qi_t1"
           ,"ads_sa_settlement_trade_all_qi_t1", "ads_sa_settlement_stock_holding_qi_t1"
           ,"ads_sa_settlement_account_property_finance_qi_t1","dim_sa_pub_settle_exchange_rate_df"
           ,"dwd_sas_acc_asset_account_df"],
    retries=50,
    dag=dag
)

spark_task2 = BashOperator(
    task_id=task2,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table2}.sh" + " {{ ds }} " + curr_env + " " + quarter_choose
)
# monitor_task2 = BashOperator(
#     task_id='monitor_%s' %(table2),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table2} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table2}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
# )
sr_sync_task2 = BashOperator(
    task_id='SYNC-SR_%s' % (task2),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table2}.sh" +" {{ cur_quarter(ds) }} "+ curr_env
)
dummy >> check_task2 >> spark_task2 >> sr_sync_task2 >> mid

#####################################2023-03-13 21:35:12##################################
table3 = "ads_sa_settlement_account_property_finance_qi"
task3  = f"{table3}_t1"
check_task3 = TableCheckOperator(
    task_id='tableCheck_%s' % (task3),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_account_base_info_di", "dws_sas_pty_user_info_df",
           "dim_sa_pub_settle_exchange_rate_df", "dws_sas_ast_client_fund_inf_di", "ads_sa_settlement_trade_all_qi_t1",
           "ads_sa_settlement_stock_holding_qi_t1","ads_sa_statement_client_cashmovement_qi_t1"
           ,"dim_sa_pub_trade_date_df"],
    retries=50,
    dag=dag
)

spark_task3 = BashOperator(
    task_id=task3,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table3}.sh" + " {{ ds }} " + curr_env + " " + quarter_choose
)
# monitor_task3 = BashOperator(
#     task_id='monitor_%s' %(table3),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table3} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table3}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
# )
sr_sync_task3 = BashOperator(
    task_id='SYNC-SR_%s' % (task3),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table3}.sh" +" {{ cur_quarter(ds) }} "+ curr_env
)
dummy >> check_task3 >> spark_task3 >> sr_sync_task3 >> mid

#####################################2023-03-13 21:35:12##################################
table4 = "ads_sa_settlement_interest_summary_inf_qi"
task4  = f"{table4}_t1"
check_task4 = TableCheckOperator(
    task_id='tableCheck_%s' % (task4),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dwd_sas_ast_asset_money_balance_pat_di", "dwd_sas_agt_extended_interest_rate_di",
           "dim_sa_pub_trade_date_df", "dws_sas_pty_user_info_df"],
    retries=50,
    dag=dag
)

spark_task4 = BashOperator(
    task_id=task4,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table4}.sh" + " {{ ds }} " + curr_env + " " + quarter_choose
)
# monitor_task4 = BashOperator(
#     task_id='monitor_%s' %(table4),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table4} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table4}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
# )
sr_sync_task4 = BashOperator(
    task_id='SYNC-SR_%s' % (task4),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table4}.sh" +" {{ cur_quarter(ds) }} "+ curr_env
)
dummy >> check_task4 >> spark_task4 >> sr_sync_task4 >> mid

#####################################2023-03-13 21:35:12##################################
table5 = "ads_sa_settlement_stock_holding_qi"
task5  = f"{table5}_t1"
check_task5 = TableCheckOperator(
    task_id='tableCheck_%s' % (task5),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_ast_client_stock_inf_di", "dws_sas_pty_account_base_info_di"
           ,"dim_sa_pub_settle_exchange_rate_df","dim_sa_pub_trade_date_df","dwd_sas_agt_control_valve_di"
           ,"dws_sas_ast_client_fund_inf_di","dim_sa_pub_stock_basic_inf_df","dwd_sas_trd_statement_holding_info_di"
           ,"dwd_sas_trd_statement_base_info_di","dws_sas_pty_user_info_df"],
    retries=50,

    dag=dag
)

spark_task5 = BashOperator(
    task_id=task5,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table5}.sh" + " {{ ds }} " + curr_env + " " + quarter_choose
)
# monitor_task5 = BashOperator(
#     task_id='monitor_%s' %(table5),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table5} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table5}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
# )
sr_sync_task5 = BashOperator(
    task_id='SYNC-SR_%s' % (task5),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table5}.sh" +" {{ cur_quarter(ds) }} "+ curr_env
)
dummy >> check_task5 >> spark_task5 >> sr_sync_task5 >> mid

#####################################2023-03-13 21:35:12##################################
table6 = "ads_sa_statement_client_cashmovement_qi"
task6  = f"{table6}_t1"
check_task6 = TableCheckOperator(
    task_id='tableCheck_%s' % (task6),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dim_sa_pub_settle_exchange_rate_df", "dim_sa_pub_trade_date_df", "dws_sas_pty_user_info_df",
           "dwd_sas_pub_report_include_biz_code_df", "dim_sa_pub_stock_basic_inf_df","dws_sas_trd_client_fund_jour_di",
           "dws_sas_ast_client_fund_inf_di", "dws_sas_trd_client_trade_success_detail_di", "dws_sas_trd_settlement_trade_detail_di"],
    retries=50,
    dag=dag
)

spark_task6 = BashOperator(
    task_id=task6,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table6}.sh" + " {{ ds }} " + curr_env + " " + quarter_choose
)
# monitor_task6 = BashOperator(
#     task_id='monitor_%s' %(table6),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table6} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table6}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
# )
sr_sync_task6 = BashOperator(
    task_id='SYNC-SR_%s' % (task6),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table6}.sh" +" {{ cur_quarter(ds) }} "+ curr_env
)
dummy >> check_task6 >> spark_task6 >> sr_sync_task6 >> mid

#####################################2023-03-13 21:35:12##################################
table7 = "ads_sa_statement_client_stockmovement_qi"
task7  = f"{table7}_t1"
check_task7 = TableCheckOperator(
    task_id='tableCheck_%s' % (task7),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_user_info_df", "dwd_sas_pub_report_include_biz_code_df",
           "dws_sas_trd_client_branch_stockjour_di",
           "dim_sa_pub_stock_basic_inf_df", "dim_sa_pub_trade_date_df"
           ,"dwd_sas_trd_statement_shares_info_di","dwd_sas_trd_statement_base_info_di"],
    retries=50,
    dag=dag
)

spark_task7 = BashOperator(
    task_id=task7,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table7}.sh" + " {{ ds }} " + curr_env + " " + quarter_choose
)
# monitor_task7 = BashOperator(
#     task_id='monitor_%s' %(table7),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table7} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table7}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
# )
sr_sync_task7 = BashOperator(
    task_id='SYNC-SR_%s' % (task7),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table7}.sh" +" {{ cur_quarter(ds) }} "+ curr_env
)
dummy >> check_task7 >> spark_task7 >> sr_sync_task7 >> mid

#####################################2023-03-13 21:35:12##################################
table8 = "ads_sa_settlement_trade_all_qi"
task8  = f"{table8}_t1"
check_task8 = TableCheckOperator(
    task_id='tableCheck_%s' % (task8),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_trd_settlement_trade_detail_di", "dws_sas_trd_client_trade_success_detail_di"
           ,"dim_sa_pub_trade_date_df","dim_sa_pub_settle_exchange_rate_df","dws_sas_trd_client_success_entrust_di"
           ,"dwd_sas_trd_statement_trade_info_di","dwd_sas_trd_statement_base_info_di"],
    retries=50,
    dag=dag
)

spark_task8 = BashOperator(
    task_id=task8,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table8}.sh" + " {{ ds }} " + curr_env + " " + quarter_choose
)
# monitor_task8 = BashOperator(
#     task_id='monitor_%s' %(table8),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table8} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table8}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
# )
sr_sync_task8 = BashOperator(
    task_id='SYNC-SR_%s' % (task8),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table8}.sh" +" {{ cur_quarter(ds) }} "+ curr_env
)
dummy >> check_task8 >> spark_task8 >> sr_sync_task8 >> mid
#####################################2025-06-09 17:35:12##################################
table9 = "ads_sa_settlement_portfolio_overview_qi"
task9  = f"{table9}_t1"
check_task9 = TableCheckOperator(
    task_id='tableCheck_%s' % (task9),
    conn_id='airflow_db',
    database_type='mysql',
    table=["dws_sas_pty_account_base_info_di", "dws_sas_pty_user_info_df"
        ,"dim_sa_pub_settle_exchange_rate_df","dws_sas_ast_client_fund_inf_di"
        ,'ads_sa_settlement_stock_holding_qi_t1',"dim_sa_pub_trade_date_df"],
    retries=50,
    dag=dag
)

spark_task9 = BashOperator(
    task_id=task9,
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {ads_script_dir}/{table9}.sh" + " {{ ds }} " + curr_env + " " + quarter_choose
)
# monitor_task9 = BashOperator(
#     task_id='monitor_%s' %(table9),
#     dag=dag,
#     execution_timeout=timedelta(seconds=3000),
#     priority_weight=int(10),
#     bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table9} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table9}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
# )
sr_sync_task9 = BashOperator(
    task_id='SYNC-SR_%s' % (task9),
    dag=dag,
    priority_weight=int(10),
    bash_command=f" sh {sr_script_dir}/table/{table9}.sh" +" {{ cur_quarter(ds) }} "+ curr_env
)
dummy >> check_task9 >> spark_task9 >> sr_sync_task9 >> mid
