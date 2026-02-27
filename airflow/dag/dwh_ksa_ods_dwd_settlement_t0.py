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
    'DWH-KSA-ODS-DWD-SETTLEMENT-T0',
    default_args=default_args,
    schedule_interval="30 17 * * *",
    concurrency=10,
)

settle_check_t0 = ExternalTaskSensor(
    task_id='settle_check_t0',
    external_dag_id='DWH-KSA-SETTLE-BIT-T0',
    external_task_id='checkSettleBitSAT0',
    execution_delta=timedelta(minutes=3),
    timeout=600,
    allowed_states=['success', 'skipped'],
    mode='reschedule',
    retries=50,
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
    'ods_ksa_cif_customer_address_info_di': {'table': 'dwd_sas_pty_customer_address_info_df', 'weight': '10'}
    # ==============================INSERT-FLAG==============================#
    ,'ods_ksa_orionbroker_trading_calendar_date_df':{'table':'dwd_sas_pub_trading_calendar_date_df','weight':'5'}
    , 'ods_ksa_broker_money_account_balance_log_di': {'table': 'dwd_sas_trd_money_account_balance_log_di', 'weight': '10'}
    ,'ods_ksa_hq_fin_saudi_market_data_df':{'table':'dwd_sas_var_saudi_market_data_df','weight':'5'}
    ,'ods_ksa_us_base_fo_cstm_shs_df':{'table':'dwd_sas_var_sahm_us_fo_cstm_shs_df','weight':'5'}
    , 'ods_ksa_kh_account_apply_di': {'table': 'dwd_sas_agt_account_apply_df', 'weight': '5'}
    , 'ods_ksa_broker_asset_account_di': {'table': 'dwd_sas_acc_asset_account_df', 'weight': '10'}
    , 'ods_ksa_userinfo_member_attribution_node_di': {'table': 'dwd_sas_chn_member_attribution_node_df', 'weight': '5'}
    , 'ods_ksa_member_member_di': {'table': 'dwd_sas_pty_member_df', 'weight': '10'}
    , 'ods_ksa_broker_account_owner_di': {'table': 'dwd_sas_pty_account_owner_di', 'weight': '10'}
    , 'ods_ksa_broker_account_owner_info_di': {'table': 'dwd_sas_pty_account_owner_info_di', 'weight': '10'}
    , 'ods_ksa_broker_us_option_info_di': {'table': 'dwd_sas_var_us_option_info_di', 'weight': '10'}
    , 'ods_ksa_broker_security_basic_info_di': {'table': 'dwd_sas_var_security_basic_info_di', 'weight': '10'}
    , 'ods_ksa_hq_security_definition_df': {'table': 'dwd_sas_var_hk_security_definition_df', 'weight': '10'}
    , 'ods_ksa_us_hq_security_definition_df': {'table': 'dwd_sas_var_us_security_definition_df', 'weight': '10'}
    , 'ods_ksa_us_option_security_definition_di': {'table': 'dwd_sas_var_option_security_definition_df', 'weight': '10'}
    , 'ods_ksa_money_member_money_deposit_di': {'table': 'dwd_sas_agt_member_money_deposit_df', 'weight': '5'}
    , 'ods_ksa_cif_customer_base_info_di': {'table': 'dwd_sas_pty_customer_base_info_df', 'weight': '10'}
    , 'ods_ksa_channel_market_channel_org_df': {'table': 'dwd_sas_chn_market_channel_org_df', 'weight': '5'}
    , 'ods_ksa_cif_customer_fund_account_di': {'table': 'dwd_sas_acc_customer_fund_account_df', 'weight': '10'}
    , 'ods_ksa_channel_market_channel_df': {'table': 'dwd_sas_pub_market_channel_df', 'weight': '10'}
    , 'ods_ksa_cif_customer_identity_info_di': {'table': 'dwd_sas_pty_customer_identity_info_df', 'weight': '10'}
    , 'ods_ksa_settle_trade_view_for_app_di': {'table': 'dwd_sas_trd_trade_view_for_app_di', 'weight': '10'}
    , 'ods_ksa_settle_all_security_success_entrust_di': {'table': 'dwd_sas_trd_all_security_success_entrust_di', 'weight': '10'}
    , 'ods_ksa_settle_settlement_detail_record_pat_di': {'table': 'dwd_sas_trd_settlement_detail_record_pat_di', 'weight': '10'}
    , 'ods_ksa_hq_general_security_definition_df': {'table': 'dwd_sas_var_sa_security_definition_df', 'weight': '10'}
    , 'ods_ksa_borker_base_money_account_di': {'table': 'dwd_sas_acc_base_money_account_di', 'weight': '5'}
    , 'ods_ksa_orionbroker_adviser_account_owner_di': {'table': 'dwd_sas_pty_adviser_account_owner_di', 'weight': '5'}
    , 'ods_ksa_orionbroker_adviser_df': {'table': 'dwd_sas_pty_adviser_di', 'weight': '5'}
    , 'ods_ksa_settle_exchange_rate_df': {'table': 'dwd_sas_pub_settle_exchange_rate_df', 'weight': '10'}
    , 'ods_ksa_settle_us_security_success_entrust_di': {'table': 'dwd_sas_trd_us_security_success_entrust_di', 'weight': '10'}
    , 'ods_ksa_orionbroker_muster_trade_date_plan_df': {'table': 'dwd_sas_pub_muster_trade_date_plan_df', 'weight': '5'}
    # 20240625 新增 受dws_sas_pty_user_info_df影响
    , 'ods_hs_cif_customer_ext_info_di': {'table': 'dwd_sa_pty_customer_ext_info_di', 'weight': '5'}
    , 'ods_hs_cif_customer_financial_profile_di': {'table': 'dwd_sa_pty_customer_financial_profile_di', 'weight': '5'}
    , 'ods_hs_cif_customer_work_info_di': {'table': 'dwd_sa_pty_customer_work_info_di', 'weight': '5'}
    , 'ods_ksa_dict_dict_region_sa_df': {'table': 'dwd_sa_pub_dict_region_sa_df', 'weight': '10'}
    , 'ods_ksa_cif_customer_state_info_di': {'table': 'dwd_sas_pty_customer_state_info_df', 'weight': '10'}


}

ods_ksa_orionbroker_trading_calendar_date_api_df_task_t0 = BashOperator(
    task_id="ods_ksa_orionbroker_trading_calendar_date_api_df_t0",
    dag=dag,
    priority_weight=10,
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script_dir}/ods_ksa_orionbroker_trading_calendar_date_api_df.sh" + " {{ next_ds }} " + f" {curr_env}"
)

dwd_sas_pub_trading_calendar_date_api_df_task_t0 = BashOperator(
    task_id="dwd_sas_pub_trading_calendar_date_api_df_t0",
    dag=dag,
    priority_weight=10,
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/dwd_sas_pub_trading_calendar_date_api_df.sh " + "{{ next_ds }} " + f" {curr_env} {sync_type}"
)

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
    if first_table == 'ods_ksa_orionbroker_trading_calendar_date_df':
        start >> settle_check_t0 >> first_task >> second_task >> ods_ksa_orionbroker_trading_calendar_date_api_df_task_t0 >> dwd_sas_pub_trading_calendar_date_api_df_task_t0 >> end
    else:
        start >> settle_check_t0 >> first_task >> second_task >> end

if __name__ == "__main__":
    dag.cli()
