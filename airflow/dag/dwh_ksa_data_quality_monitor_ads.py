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
    dag_id='DWH-KSA-DATA-QUALITY-MONITOR-ADS',
    default_args=default_args,
    schedule_interval="45 00 * * *",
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
    'ads_sa_bss_report_account_interest_log_di': {'priority': 10}
    , 'ads_sa_app_einvoice_client_tax_data_di': {
        'priority': 10
    }
    , 'ads_sa_bss_report_active_client_month_di': {'priority': 10}
    , 'ads_sa_bss_report_cash_balance_summary_di': {'priority': 10}
    , 'ads_sa_bss_report_client_analysis_turnover_di': {'priority': 10}
    #, 'ads_sa_bss_report_cross_trade_data_di': {'priority': 10}
    , 'ads_sa_bss_report_daily_transcation_summary_di': {'priority': 10}
    , 'ads_sa_bss_report_daily_transcation_summary_v2_di': {'priority': 10}
    , 'ads_sa_bss_report_interest_income_summary_di': {'priority': 10}
    , 'ads_sa_bss_report_short_penalty_budget_di': {'priority': 10}
    , 'ads_sa_bss_report_stock_overdrawn_di': {'priority': 10}
    , 'ads_sa_bss_report_success_trade_detail_di': {'priority': 10}
    , 'ads_sa_bss_report_transaction_enquiry_di': {'priority': 10}
    , 'ads_sa_bss_report_turnover_listing_di': {'priority': 10}
    , 'ads_sa_crm_cps_user_data_di': {'priority': 10}
    , 'ads_sa_crm_cps_settlement_commission_di': {'priority': 10}
    # ,'ads_sa_settlement_account_base_info_qi': {'priority': 10}
    # ,'ads_sa_settlement_account_property_finance_qi': {'priority': 10}
    # ,'ads_sa_settlement_interest_summary_inf_qi': {'priority': 10}
    # ,'ads_sa_settlement_stock_holding_qi': {'priority': 10}
    # ,'ads_sa_settlement_trade_all_qi': {'priority': 10}
    # ,'ads_sa_statement_client_cashmovement_qi': {'priority': 10}
    # ,'ads_sa_statement_client_stockmovement_qi': {'priority': 10}
    , 'ads_sa_bss_report_stock_holding_risk_di': {'priority': 10}
    , 'ads_sa_bss_report_trade_amount_edi_di': {'priority': 10}
    , 'ads_sa_email_business_situation_data_mi': {'priority': 10}
    , 'ads_sa_bss_report_client_margin_call_history_di': {'priority': 10}
    , 'ads_sa_bss_report_option_exercise_di': {'priority': 10}
    , 'ads_sa_user_profile_asset_attribute_di': {'priority': 10}
    , 'ads_sa_user_profile_marketing_attribute_di': {'priority': 10}
    , 'ads_sa_user_profile_core_behavior_df': {'priority': 10}
    , 'ads_sa_user_profile_transaction_information_df': {'priority': 10}
    , 'ads_sa_user_profile_user_base_information_df': {'priority': 10}
    , 'ads_sa_data_client_income_data_di': {'priority': 10}
    , 'ads_sa_data_client_income_data_member_di': {'priority': 10}
    , 'ads_sa_bss_report_client_master_data_df': {'priority': 10}
    , 'ads_sa_app_order_realized_pnl_di': {'priority': 10}
    , 'ads_sa_bss_report_mutual_fund_investing_di': {'priority': 10}
    , 'ads_sa_data_mkt_coupon_usage_detail_di': {'priority': 10}
    , 'ads_sa_data_client_huoke_loss_di': {'priority': 10}
    , 'ads_sa_data_client_trade_detail_data_di': {'priority': 10}
    , 'ads_sa_app_trade_order_merge_df': {'priority': 10}
    , 'ads_sa_data_client_user_churn_event_di': {'priority': 10}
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
# ======================================================================================================================
table01 = "ads_sa_bss_report_trust_account_di"

check_task01 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (table01),
    conn_id='airflow_db',
    database_type='mysql',
    table=[f'SYNC-SR_{table01}'],
    retries=100,
    retry_delay=timedelta(minutes=3),
    #   ding=[Developer.Seven.value],
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)
#  ds、next_ds只有在执行时才能获取到，此处方便引用
monitor_task01 = BashOperator(
    task_id=f"monitor_{table01}",
    dag=dag,
    #       ding=[Developer.Seven.value],
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(20),
    bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table01} {data_date} {curr_env}  instance_date={instance_date}#data_date={data_date}#monitor_task_id=monitor_{table01}#dag_name={dag.dag_id}#schedule_time=" + "{{ ts }}"
)

start >> check_task01 >> monitor_task01 >> end
# ======================================================================================================================

table02 = "ads_sa_data_huoke_compare_business_email_di"

check_task02 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (table02),
    conn_id='airflow_db',
    database_type='mysql',
    table=['ads_sa_data_client_channel_detail_huoke_di', 'ads_sa_email_business_situation_data_di'],
    retries=100,
    retry_delay=timedelta(minutes=5),
    ding_on_retry=False,
    ding_on_failure=True,
    dag=dag
)

monitor_task02 = BashOperator(
    task_id=f"monitor_{table02}",
    dag=dag,
    execution_timeout=timedelta(seconds=3000),
    priority_weight=int(10),
    bash_command=f" sh {template_dir}/spark/monitor/data_quality_monitor.sh {table02} {data_date} {curr_env} instance_date={{{{ds}}}}#data_date={{{{ds}}}}#monitor_task_id=monitor_{table02}#dag_name={dag.dag_id}#schedule_time={{{{ts}}}}"
)

start >> check_task02 >> monitor_task02 >> end
# ======================================================================================================================

table03 = "ads_sa_ad_report_daily_snapchat_df"

check_task03 = TableCheckOperator(
    task_id='tableCheck_monitor_%s' % (table03),
    conn_id='airflow_db',
    database_type='mysql',
    table=['ads_sa_ad_report_daily_snapchat_df'],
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
    table=['ads_sa_ad_report_daily_facebook_df'],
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
    table=['ads_sa_ad_report_daily_moloco_df'],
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
