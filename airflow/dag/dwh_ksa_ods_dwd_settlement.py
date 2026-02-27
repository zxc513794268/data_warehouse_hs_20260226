from airflow import DAG
from datetime import datetime, timedelta, time
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
import os
from utils.callback import success_callback
from airflow.sensors.time_sensor import TimeSensor

# 需修改变量-start
sqoop_script_dir = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
sync_type = Variable.get("sync_type")

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
# 需修改变量-end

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
    #    'timezone': 'Asia/Riyadh' , # 设置时区为沙特时区
}
dag = DAG(
    'DWH-KSA-ODS-DWD-SETTLEMENT',
    default_args=default_args,
    schedule_interval="05 00 * * *",
    concurrency=16,
)

settle_check = ExternalTaskSensor(
    task_id='settle_check',
    external_dag_id='DWH-KSA-SETTLE-BIT',
    external_task_id='checkSettleBitSA',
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

time_sensor_0300 = TimeSensor(
    task_id='time_sensor_0300',
    target_time=time(hour=3, minute=00),
    poke_interval=60 * 10,
    mode='reschedule',
    dag=dag
)

conf_check = {'ods_ksa_msg_sms_message_di': {'table': 'dwd_sa_chn_sms_message_di', 'weight': '5'}
              # ==============================INSERT-FLAG==============================#
    ,'ods_ksa_hs_activity_member_sign_record_di':{'table':'dwd_sa_mkt_member_sign_record_di','weight':'5'}
    ,'ods_ksa_act_member_bet_record_di':{'table':'dwd_sa_mkt_member_bet_record_df','weight':'5'}
    ,'ods_ksa_college_article_seo_df':{'table':'dwd_sas_mkt_article_seo_df','weight':'5'}
    ,'ods_ksa_cms_cms_content_seo_df':{'table':'dwd_sas_mkt_cms_content_seo_df','weight':'5'}
    ,'ods_ksa_marketing_link_marketing_link_df':{'table':'dwd_sas_mkt_marketing_link_df','weight':'5'}
    ,'ods_ksa_orionbroker_trading_calendar_date_df':{'table':'dwd_sas_pub_trading_calendar_date_df','weight':'5'}
    ,'ods_ksa_hq_general_security_definition_extend_df':{'table':'dwd_sas_var_sa_security_definition_extend_df','weight':'10'}
    ,'ods_ksa_money_exchange_rate_df':{'table':'dwd_sas_pub_money_exchange_rate_df','weight':'10'}
    ,'ods_ksa_broker_exchange_rate_df':{'table':'dwd_sas_pub_exchange_rate_df','weight':'10'}
    ,'ods_ksa_broker_fee_plan_df':{'table':'dwd_sas_pub_fee_plan_df','weight':'10'}
    ,'ods_ksa_broker_margin_ratio_di':{'table':'dwd_sas_agt_margin_ratio_di','weight':'10'}
    ,'ods_ksa_broker_custodian_info_df':{'table':'dwd_sas_pty_custodian_info_df','weight':'10'}
    ,'ods_ksa_broker_money_balance_operation_di':{'table':'dwd_sas_ast_money_balance_operation_df','weight':'10'}
    ,'ods_ksa_broker_money_inflated_operation_di':{'table':'dwd_sas_broker_money_inflated_operation_df','weight':'10'}
    ,'ods_ksa_broker_account_owner_communication_di':{'table':'dwd_sas_pty_account_owner_communication_df','weight':'10'}
    ,'ods_ksa_broker_asset_account_transfer_log_di':{'table':'dwd_sas_ast_asset_account_transfer_log_df','weight':'10'}
    ,'ods_ksa_bssjs_account_owner_whtrate_di':{'table':'dwd_sas_acc_account_owner_whtrate_df','weight':'10'}
    ,'ods_ksa_broker_formula_configure_df':{'table':'dwd_sas_agt_formula_configure_di','weight':'10'}
    ,'ods_ksa_bsscontrol_risk_security_calc_backup_di':{'table':'dwd_sas_agt_risk_security_calc_backup_di','weight':'10'}
    ,'ods_ksa_msg_sms_auth_code_di':{'table':'dwd_sa_mkt_sms_auth_code_di','weight':'5'}
    ,'ods_ksa_misc_record_date_change_log_di':{'table':'dwd_sas_agt_record_date_change_log_di','weight':'10'}
    ,'ods_ksa_bss_auto_trade_task_relation_df':{'table':'dwd_sas_agt_auto_trade_task_relation_di','weight':'10'}
    ,'ods_hs_control_risk_notify_di':{'table':'dwd_sas_agt_risk_notify_df','weight':'5'}
    ,'ods_ksa_permission_member_hq_permission_log_di':{'table':'dwd_sas_trd_member_hq_permission_log_di','weight':'5'}
    ,'ods_ksa_permission_member_hq_permission_di':{'table':'dwd_sas_agt_member_hq_permission_df','weight':'5'}
    ,'ods_ksa_msg_sms_send_record_di':{'table':'dwd_sa_chn_msg_sms_send_record_di','weight':'5'}
    ,'ods_ksa_permission_hq_permission_address_info_di':{'table':'dwd_sas_agt_hq_permission_address_info_df','weight':'5'}
    ,'ods_ksa_broker_branch_holding_info_di':{'table':'dwd_sas_pty_branch_holding_info_di','weight':'10'}
    ,'ods_ksa_settle_option_expire_risk_di':{'table':'dwd_sas_trd_option_expire_risk_di','weight':'10'}
    ,'ods_ksa_bsscontrol_risk_margin_call_df':{'table':'dwd_sas_agt_control_valve_di','weight':'5'}
    ,'ods_ksa_broker_fix_account_di':{'table':'dwd_sas_pty_fix_account_df','weight':'10'}
    ,'ods_ksa_settle_us_option_exercise_record_di':{'table':'dwd_sas_ast_us_option_exercise_record_di','weight':'10'}
    ,'ods_ksa_oms_us_execution_report_di':{'table':'dwd_sas_trd_us_execution_report_di','weight':'5'}
    , 'ods_ksa_settle_all_branch_holding_detail_pat_di': {'table': 'dwd_sas_ast_all_branch_holding_detail_pat_di', 'weight': '10'}
    , 'ods_ksa_settle_us_security_holding_pat_new_di': {'table': 'dwd_sas_ast_us_security_holding_pat_new_di',
                                                        'weight': '10'}
    , 'ods_ksa_bssjs_trade_rectify_msg_di': {'table': 'dwd_sas_trd_trade_rectify_msg_di', 'weight': '10'}
    , 'ods_ksa_settle_trade_view_for_app_di': {'table': 'dwd_sas_trd_trade_view_for_app_di', 'weight': '10'}
    , 'ods_ksa_bss_margin_contract_di': {'table': 'dwd_sas_agt_margin_contract_di', 'weight': '10'}
    , 'ods_ksa_misc_margin_contract_fee_log_di': {'table': 'dwd_sas_agt_margin_contract_fee_log_di', 'weight': '10'}
    , 'ods_ksa_email_message_di': {'table': 'dwd_sa_chn_email_message_di', 'weight': '5'}
    , 'ods_ksa_push_message_di': {'table': 'dwd_sa_chn_push_message_di', 'weight': '5'}
    , 'ods_ksa_send_msg_task_di': {'table': 'dwd_sa_chn_send_msg_task_di', 'weight': '5'}
    , 'ods_ksa_msg_msg_event_log_di': {'table': 'dwd_sa_chn_msg_event_log_di', 'weight': '5'}
    , 'ods_ksa_broker_short_penalty_detail_di': {'table': 'dwd_sas_ast_short_penalty_detail_di', 'weight': '10'}
    , 'ods_ksa_msg_message_receipt_di': {'table': 'dwd_sa_chn_message_receipt_di', 'weight': '5'}
    , 'ods_ksa_msg_internal_message_di': {'table': 'dwd_sa_chn_internal_message_di', 'weight': '5'}
    , 'ods_ksa_act_member_invited_record_di': {'table': 'dwd_sa_mkt_member_invited_record_df', 'weight': '5'}
    , 'ods_ksa_settle_settlement_detail_record_pat_di': {'table': 'dwd_sas_trd_settlement_detail_record_pat_di',
                                                         'weight': '10'}
    , 'ods_ksa_settle_all_security_success_entrust_di': {'table': 'dwd_sas_trd_all_security_success_entrust_di',
                                                         'weight': '10'}
    , 'ods_ksa_report_include_biz_code_df': {'table': 'dwd_sas_pub_report_include_biz_code_df', 'weight': '5'}
    , 'ods_ksa_hq_history_hq_day_data_di': {'table': 'dwd_sas_var_sa_hq_day_data_di', 'weight': '20'}
    , 'ods_ksa_hq_general_security_definition_df': {'table': 'dwd_sas_var_sa_security_definition_df', 'weight': '20'}
    , 'ods_ksa_orionbroker_adviser_account_owner_di': {'table': 'dwd_sas_pty_adviser_account_owner_di', 'weight': '5'}
    , 'ods_ksa_money_broker_bank_card_df': {'table': 'dwd_sas_var_broker_bank_card_df', 'weight': '5'}
    , 'ods_ksa_money_bank_info_df': {'table': 'dwd_sas_var_bank_info_df', 'weight': '5'}
    , 'ods_ksa_orionbroker_muster_trade_date_plan_df': {'table': 'dwd_sas_pub_muster_trade_date_plan_df', 'weight': '5'}
    , 'ods_ksa_settle_us_branch_holding_detail_pat_di': {'table': 'dwd_sas_ast_us_branch_holding_detail_pat_di',
                                                         'weight': '10'}
    , 'ods_ksa_settle_branch_holding_detail_pat_di': {'table': 'dwd_sas_ast_branch_holding_detail_pat_di',
                                                      'weight': '10'}
    , 'ods_ksa_settle_margin_ratio_di': {'table': 'dwd_sas_agt_settle_margin_ratio_di', 'weight': '10'}
    , 'ods_ksa_oms_execution_report_di': {'table': 'dwd_sas_trd_execution_report_di', 'weight': '5'}
    , 'ods_ksa_settle_security_holding_pat_di': {'table': 'dwd_sas_ast_security_holding_pat_di', 'weight': '5'}
    , 'ods_ksa_settle_customer_equity_di': {'table': 'dwd_sas_ast_customer_equity_di', 'weight': '10'}
    , 'ods_ksa_broker_extended_interest_rate_df': {'table': 'dwd_sas_agt_extended_interest_rate_di', 'weight': '10'}
    , 'ods_ksa_settle_equity_action_plan_di': {'table': 'dwd_sas_agt_equity_action_plan_di', 'weight': '10'}
    , 'ods_ksa_settle_security_success_entrust_di': {'table': 'dwd_sas_trd_security_success_entrust_di', 'weight': '10'}
    , 'ods_ksa_oms_stock_trade_entrust_di': {'table': 'dwd_sas_trd_stock_trade_entrust_di', 'weight': '10'}
    , 'ods_ksa_borker_base_money_account_di': {'table': 'dwd_sas_acc_base_money_account_di', 'weight': '10'}
    , 'ods_ksa_broker_branch_detail_holding_log_di': {'table': 'dwd_sas_ast_branch_detail_holding_log_di',
                                                      'weight': '10'}
    , 'ods_ksa_broker_money_charge_di': {'table': 'dwd_sas_agt_money_charge_di', 'weight': '10'}
    , 'ods_ksa_broker_money_draw_di': {'table': 'dwd_sas_ast_money_draw_di', 'weight': '10'}
    , 'ods_ksa_broker_us_branch_detail_holding_log_di': {'table': 'dwd_sas_ast_us_branch_detail_holding_log_di',
                                                         'weight': '10'}
    , 'ods_ksa_settle_us_trade_file_di': {'table': 'dwd_sas_trd_us_trade_record_file_di', 'weight': '10'}
    , 'ods_ksa_settle_hkex_trade_record_di': {'table': 'dwd_sas_trd_hkex_trade_record_file_di', 'weight': '10'}
    , 'ods_ksa_settle_exchange_rate_df': {'table': 'dwd_sas_pub_settle_exchange_rate_df', 'weight': '10'}
    , 'ods_ksa_settle_us_security_success_entrust_di': {'table': 'dwd_sas_trd_us_security_success_entrust_di',
                                                        'weight': '10'}
    , 'ods_ksa_settle_us_security_holding_pat_di': {'table': 'dwd_sas_ast_us_security_holding_pat_di', 'weight': '10'}
    , 'ods_ksa_settle_asset_money_balance_pat_di': {'table': 'dwd_sas_ast_asset_money_balance_pat_di', 'weight': '10'}
    , 'ods_ksa_broker_us_holding_log_di': {'table': 'dwd_sas_ast_us_holding_log_di', 'weight': '10'}
    , 'ods_ksa_broker_stock_holding_log_di': {'table': 'dwd_sas_ast_stock_holding_log_di', 'weight': '10'}
    , 'ods_ksa_broker_money_account_balance_log_di': {'table': 'dwd_sas_trd_money_account_balance_log_di',
                                                      'weight': '10'}
    , 'ods_ksa_broker_customer_interest_log_di': {'table': 'dwd_sas_ast_customer_interest_log_di', 'weight': '10'}
    , 'ods_ksa_orionbroker_adviser_df': {'table': 'dwd_sas_pty_adviser_di', 'weight': '5'}
    , 'ods_ksa_control_risk_info_df': {'table': 'dwd_sas_agt_risk_info_df', 'weight': '5'}
    , 'ods_ksa_control_risk_margin_call_df': {'table': 'dwd_sas_agt_risk_margin_call_df', 'weight': '5'}
    , 'ods_ksa_permission_quote_statement_data_di': {'table': 'dwd_sas_agt_quote_statement_data_df', 'weight': '5'}
    , 'ods_ksa_userinfo_biz_access_control_df': {'table': 'dwd_sas_agt_biz_access_control_df', 'weight': '5'}
    , 'ods_ksa_crm_accredited_investor_di': {'table': 'dwd_sas_pty_accredited_investor_df', 'weight': '5'}
    , 'ods_ksa_orionbroker_adviser_bonus_df': {'table': 'dwd_sas_agt_adviser_bonus_df', 'weight': '5'}
    , 'ods_ksa_orionbroker_adviser_account_owner_log_di': {'table': 'dwd_sas_pty_adviser_account_owner_log_di',
                                                           'weight': '5'}
    , 'ods_ksa_orionbroker_asset_account_adviser_bonus_df': {'table': 'dwd_sas_agt_asset_account_adviser_bonus_df',
                                                             'weight': '5'}
    , 'ods_ksa_orionbroker_bonus_entrust_way_df': {'table': 'dwd_sas_pub_bonus_entrust_way_df', 'weight': '1'}}

ods_ksa_orionbroker_trading_calendar_date_api_df_task = BashOperator(
    task_id="ods_ksa_orionbroker_trading_calendar_date_api_df",
    dag=dag,
    priority_weight=10,
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {sqoop_script_dir}/ods_ksa_orionbroker_trading_calendar_date_api_df.sh" + " {{ ds }} " + f" {curr_env}"
)

dwd_sas_pub_trading_calendar_date_api_df_task = BashOperator(
    task_id="dwd_sas_pub_trading_calendar_date_api_df",
    dag=dag,
    priority_weight=10,
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/dwd_sas_pub_trading_calendar_date_api_df.sh " + "{{ ds }} " + f" {curr_env} {sync_type}"
)

for first_table in conf_check.keys():
    second_table = conf_check.get(first_table)['table']
    priority_weight = conf_check.get(first_table)['weight']

    first_task = BashOperator(
        task_id=first_table,
        dag=dag,
        priority_weight=int(priority_weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {sqoop_script_dir}/{first_table}.sh" + " {{ ds }} " + f" {curr_env} {sync_type}"
    )

    second_task = BashOperator(
        task_id=second_table,
        dag=dag,
        priority_weight=int(priority_weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {dwd_script_dir}/{second_table}.sh " + "{{ ds }} " + f" {curr_env} {sync_type}"
    )
    if first_table == 'ods_ksa_orionbroker_trading_calendar_date_df':
        start >> settle_check >> first_task >> second_task >> ods_ksa_orionbroker_trading_calendar_date_api_df_task >> dwd_sas_pub_trading_calendar_date_api_df_task >> end
    elif first_table == 'ods_ksa_msg_internal_message_di':
        start >> settle_check >> time_sensor_0300 >> first_task >> second_task >> end
    else:
        start >> settle_check >> first_task >> second_task >> end



if __name__ == "__main__":
    dag.cli()
