from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
from utils.callback import success_callback
import os

# 需修改变量-start
dag_name = 'DWH-KSA-ODS-DWD-NO-SETTLEMENT'
sqoop_script_dir = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
sync_type = Variable.get("sync_type")
os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
sr_script_dir = Variable.get("sr_script")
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
    'on_success_callback': success_callback,
}
dag = DAG(
    dag_name,
    default_args=default_args,
    schedule_interval="05 00 * * *",
    concurrency=16,
)

start = DummyOperator(
    task_id='start',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

conf_no_check = {
    'ods_ksa_orionbroker_bonus_period_detail_df': {'table': 'dwd_sas_pub_bonus_period_detail_df', 'weight': '5'}
    # ==============================INSERT-FLAG==============================#
    ,'ods_ksa_hs_sns_member_favorite_di':{'table':'dwd_sas_var_sns_member_favorite_di','weight':'5'}
    ,'ods_ksa_hs_cms_object_like_di':{'table':'dwd_sas_mkt_object_like_di','weight':'5'}
    ,'ods_ksa_hs_cms_content_statistics_di':{'table':'dwd_sas_mkt_cms_content_statistics_di','weight':'5'}
    ,'ods_ksa_hs_msgcenter_whatsapp_message_receipt_di':{'table':'dwd_sas_var_whatsapp_message_receipt_di','weight':'5'}
    ,'ods_ksa_hs_msgcenter_whatsapp_message_di':{'table':'dwd_sas_var_whatsapp_message_di','weight':'5'}
    ,'ods_hs_cond_cond_order_di':{'table':'dwd_sas_trd_cond_order_df','weight':'5'}
    ,'ods_ksa_userinfo_member_attribution_node_ad_di':{'table':'dwd_sas_chn_member_attribution_node_ad_df','weight':'5'}
    ,'ods_hs_coupon_cash_card_df':{'table':'dwd_sa_mkt_cash_card_df','weight':'5'}
    ,'ods_ksa_sns_member_tag_di':{'table':'dwd_sas_var_sns_member_tag_df','weight':'5'}
    ,'ods_ksa_crm_money_member_money_exchange_di':{'table':'dwd_sas_agt_member_money_exchange_di','weight':'5'}
    ,'ods_ksa_hs_mall_quote_product_i18n_df':{'table':'dwd_sa_pty_mall_quote_product_i18n_df','weight':'5'}
    ,'ods_ksa_cps_merchant_member_di':{'table':'dwd_sas_chn_merchant_member_df','weight':'5'}
    ,'ods_ksa_hs_activity_member_ticket_df':{'table':'dwd_sas_mkt_activity_member_ticket_df','weight':'5'}
    ,'ods_ksa_hs_sns_member_df':{'table':'dwd_sas_var_sns_member_df','weight':'5'}
    ,'ods_ksa_cms_stock_df':{'table':'dwd_sas_mkt_cms_stock_df','weight':'5'}
    ,'ods_ksa_kh_account_apply_reject_di':{'table':'dwd_sas_acc_account_apply_reject_di','weight':'5'}
    ,'ods_ksa_kh_account_apply_data_di':{'table':'dwd_sas_agt_account_apply_data_df','weight':'5'}
    ,'ods_ksa_discover_member_discover_action_log_di':{'table':'dwd_sas_pty_member_discover_action_log_di','weight':'5'}
    ,'ods_ksa_discover_member_attention_log_di':{'table':'dwd_sas_pty_member_attention_log_di','weight':'5'}
    ,'ods_ksa_member_member_device_di':{'table':'dwd_sas_pty_member_device_df','weight':'10'}
    ,'ods_sas_dict_country_df':{'table':'dwd_sas_pub_country_df','weight':'10'}
    ,'ods_ksa_member_ext_di':{'table':'dwd_sas_pty_member_ext_df','weight':'10'}
    ,'ods_hs_mall_quote_product_df':{'table':'dwd_sa_pty_mall_quote_product_df','weight':'5'}
    ,'ods_hs_mall_product_df':{'table':'dwd_sa_pty_mall_product_df','weight':'5'}
    ,'ods_ksa_misc_sys_dict_entry_df':{'table':'dwd_sa_pub_sys_dict_entry_df','weight':'10'}
    ,'ods_hs_activity_invite_task_info_di':{'table':'dwd_sa_mkt_invite_task_info_df','weight':'5'}
    ,'ods_hs_msgcenter_member_push_token_di':{'table':'dwd_pty_member_push_token_di','weight':'5'}
    ,'ods_hs_msgcenter_member_message_pref_di':{'table':'dwd_pty_member_message_pref_di','weight':'5'}
    ,'ods_hs_crm_score_detail_di':{'table':'dwd_sa_pty_score_detail_df','weight':'5'}
    ,'ods_ksa_hq_basedata_security_definition_extend_df':{'table':'dwd_sas_var_us_hk_security_definition_extend_df','weight':'5'}
    ,'ods_ksa_bss_holding_cost_log_di':{'table':'dwd_sa_ast_holding_cost_log_di','weight':'10'}
    ,'ods_ksa_act_member_mission_log_di':{'table':'dwd_sa_mkt_member_mission_log_di','weight':'5'}
    ,'ods_ksa_member_imei_di':{'table':'dwd_sas_pty_member_imei_df','weight':'10'}
    ,'ods_ksa_activity_member_reward_di':{'table':'dwd_sa_mkt_activity_member_reward_df','weight':'5'}
    ,'ods_hs_coupon_exchange_record_di':{'table':'dwd_sa_mkt_coupon_exchange_record_df','weight':'5'}
    ,'ods_hs_activity_member_mission_award_di':{'table':'dwd_mkt_member_mission_award_df','weight':'5'}
    ,'ods_ksa_crm_service_invoke_log_di':{'table':'dwd_sa_pty_service_invoke_log_di','weight':'5'}
    ,'ods_ksa_coupon_order_rebate_record_di':{'table':'dwd_sa_mkt_order_rebate_record_df','weight':'5'}
    ,'ods_ksa_coupon_member_rebate_contract_di':{'table':'dwd_sa_mkt_member_rebate_contract_df','weight':'5'}
    ,'ods_hs_coupon_trade_cash_contract_di':{'table':'dwd_sa_agt_trade_cash_contract_df','weight':'5'}
    ,'ods_ksa_money_sub_bank_account_di':{'table':'dwd_sas_agt_sub_bank_account_df','weight':'5'}
    ,'ods_hs_coupon_coupon_field_i18n_df':{'table':'dwd_sa_mkt_coupon_field_i18n_df','weight':'5'}
    ,'ods_hs_msgcenter_msg_biz_category_df':{'table':'dwd_var_msg_biz_category_df','weight':'5'}
    ,'ods_hs_msgcenter_msg_biz_type_df':{'table':'dwd_var_msg_biz_type_df','weight':'5'}
    ,'ods_ksa_cms_channel_define_df':{'table':'dwd_sas_mkt_cms_channel_define_df','weight':'5'}
    ,'ods_ksa_hs_cms_content_di':{'table':'dwd_sas_mkt_cms_content_di','weight':'5'}
    ,'ods_hs_crm_score_audit_record_di':{'table':'dwd_sa_agt_score_audit_record_di','weight':'5'}
    ,'ods_ksa_cps_merchant_channel_df':{'table':'dwd_sas_chn_merchant_channel_df','weight':'5'}
    ,'ods_ksa_cps_merchant_df':{'table':'dwd_sas_chn_merchant_df','weight':'5'}
    ,'ods_ksa_channel_market_channel_ext_df':{'table':'dwd_sas_pub_market_channel_ext_df','weight':'5'}
    ,'ods_hs_coupon_calling_external_log_di':{'table':'dwd_mkt_calling_external_log_di','weight':'5'}
    ,'ods_ksa_money_member_bank_card_di':{'table':'dwd_sas_agt_member_bank_card_df','weight':'5'}
    ,'ods_ksa_broker_fix_account_special_di':{'table':'dwd_sas_acc_fix_account_special_df','weight':'10'}
    ,'ods_ksa_broker_security_basic_info_specific_df':{'table':'dwd_sas_var_security_basic_info_specific_df','weight':'10'}
    ,'ods_ksa_ipo_stock_ipo_apply_di':{'table':'dwd_sas_agt_stock_ipo_apply_df','weight':'5'}
    ,'ods_ksa_hq_us_fin_security_specific_type_di':{'table':'dwd_sas_var_us_security_specific_type_df','weight':'5'}
    ,'ods_ksa_stock_ipo_info_df':{'table':'dwd_sas_var_stock_ipo_info_df','weight':'5'}
    ,'ods_ksa_ipo_info_attr_df':{'table':'dwd_sas_var_ipo_info_attr_df','weight':'5'}
    ,'ods_ksa_process_info_di':{'table':'dwd_sas_agt_process_info_di','weight':'5'}
    ,'ods_ksa_process_transfer_info_di':{'table':'dwd_sas_agt_process_transfer_info_di','weight':'5'}
    ,'ods_hs_msgcenter_event_msg_conf_df':{'table':'dwd_mkt_event_msg_conf_df','weight':'5'}
    ,'ods_hs_mas_mas_task_execution_log_di':{'table':'dwd_sa_mkt_task_execution_log_di','weight':'5'}
    ,'ods_hs_activity_member_invite_task_log_di':{'table':'dwd_sa_mkt_member_invite_task_log_di','weight':'5'}
    ,'ods_hs_mall_mall_member_sub_di':{'table':'dwd_sa_trd_mall_member_sub_df','weight':'5'}
    ,'ods_ksa_channel_market_channel_ad_df':{'table':'dwd_sas_pub_market_channel_ad_df','weight':'10'}
    ,'ods_hs_crm_member_fee_log_di':{'table':'dwd_agt_member_fee_log_df','weight':'5'}
    ,'ods_hs_msgcenter_email_send_record_di':{'table':'dwd_mkt_email_send_record_di','weight':'5'}
    , 'ods_hs_coupon_stock_card_di': {'table': 'dwd_mkt_stock_card_df', 'weight': '5'}
    , 'ods_hs_activity_mission_mission_set_di': {'table': 'dwd_mkt_mission_set_df', 'weight': '5'}
    , 'ods_hs_coupon_coupon_template_di': {'table': 'dwd_mkt_coupon_template_df', 'weight': '5'}
    , 'ods_sas_dict_code_value_df': {'table': 'dwd_sas_pub_code_value_df', 'weight': '10'}
    , 'ods_hs_mall_mall_order_item_di': {'table': 'dwd_sa_trd_mall_order_item_di', 'weight': '5'}
    , 'ods_hs_mall_mall_order_di': {'table': 'dwd_sa_trd_mall_order_df', 'weight': '5'}
    , 'ods_ksa_money_member_arrival_refund_di': {'table': 'dwd_sas_agt_member_arrival_refund_df', 'weight': '5'}
    , 'ods_ksa_money_broker_bank_arrival_record_di': {'table': 'dwd_sas_agt_broker_bank_arrival_record_df', 'weight': '5'}
    , 'ods_hs_mas_call_task_item_info_di': {'table': 'dwd_sa_mkt_call_task_item_info_df', 'weight': '5'}
    , 'ods_ksa_act_member_invite_reward_di': {'table': 'dwd_sa_mkt_member_invite_reward_di', 'weight': '5'}
    , 'ods_ksa_act_gift_send_record_di': {'table': 'dwd_sa_mkt_gift_send_record_di', 'weight': '5'}
    , 'ods_hs_crm_margin_permission_apply_di': {'table': 'dwd_sa_agt_margin_permission_apply_df', 'weight': '5'}
    , 'ods_ksa_dict_dict_region_sa_df': {'table': 'dwd_sa_pub_dict_region_sa_df', 'weight': '10'}
    , 'ods_ksa_cif_customer_asset_account_di': {'table': 'dwd_sas_acc_customer_asset_account_df', 'weight': '5'}
    , 'ods_hs_coupon_member_coupon_di': {'table': 'dwd_mkt_member_coupon_df', 'weight': '5'}
    , 'ods_hs_cif_customer_statement_info_di': {'table': 'dwd_sa_agt_customer_statement_info_di', 'weight': '5'}
    , 'ods_hs_hk_account_apply_bank_info_di': {'table': 'dwd_sa_agt_account_apply_bank_info_di', 'weight': '5'}
    , 'ods_hs_cif_customer_investment_profile_di': {'table': 'dwd_sa_pty_customer_investment_profile_di', 'weight': '5'}
    , 'ods_hs_cif_customer_financial_profile_di': {'table': 'dwd_sa_pty_customer_financial_profile_di', 'weight': '5'}
    , 'ods_hs_cif_customer_work_info_di': {'table': 'dwd_sa_pty_customer_work_info_di', 'weight': '5'}
    , 'ods_hs_cif_customer_ext_info_di': {'table': 'dwd_sa_pty_customer_ext_info_di', 'weight': '5'}
    , 'ods_hs_hk_account_apply_iam_data_di': {'table': 'dwd_sa_pty_account_apply_iam_data_di', 'weight': '5'}
    , 'ods_ksa_broker_us_option_info_di': {'table': 'dwd_sas_var_us_option_info_di', 'weight': '20'}
    , 'ods_ksa_broker_security_basic_info_di': {'table': 'dwd_sas_var_security_basic_info_di', 'weight': '20'}
    , 'ods_ksa_hs_cms_stock_news_di': {'table': 'dwd_sas_mkt_cms_stock_news_di', 'weight': '5'}
    , 'ods_ksa_us_base_fo_cstm_shs_df': {'table': 'dwd_sas_var_sahm_us_fo_cstm_shs_df', 'weight': '20'}
    , 'ods_ksa_hq_fin_saudi_market_data_df': {'table': 'dwd_sas_var_saudi_market_data_df', 'weight': '20'}
    , 'ods_ksa_us_option_hq_day_data_di': {'table': 'dwd_sas_var_us_option_hq_day_data_di', 'weight': '20'}
    , 'ods_ksa_act_member_invitation_di': {'table': 'dwd_sa_mkt_member_invitation_df', 'weight': '5'}
    , 'ods_ksa_kh_account_apply_di': {'table': 'dwd_sas_agt_account_apply_df', 'weight': '5'}
    , 'ods_ksa_cif_customer_address_info_di': {'table': 'dwd_sas_pty_customer_address_info_df', 'weight': '10'}
    , 'ods_ksa_userinfo_member_attribution_di': {'table': 'dwd_sas_chn_member_attribution_df', 'weight': '5'}
    , 'ods_ksa_broker_account_owner_relate_di': {'table': 'dwd_sas_acc_account_owner_relate_df', 'weight': '10'}
    , 'ods_ksa_broker_us_trade_entrust_di': {'table': 'dwd_sas_trd_us_trade_entrust_di', 'weight': '10'}
    , 'ods_ksa_oms_us_trade_order_di': {'table': 'dwd_sas_trd_us_trade_order_df', 'weight': '5'}
    , 'ods_ksa_oms_stock_trade_order_di': {'table': 'dwd_sas_trd_stock_trade_order_df', 'weight': '10'}
    , 'ods_ksa_broker_asset_account_di': {'table': 'dwd_sas_acc_asset_account_df', 'weight': '10'}
    , 'ods_ksa_kh_account_apply_log_di': {'table': 'dwd_sas_acc_account_apply_log_di', 'weight': '5'}
    , 'ods_ksa_bss_sys_plat_config_fee_df': {'table': 'dwd_sas_ast_sys_plat_config_fee_di', 'weight': '10'}
    , 'ods_ksa_cif_customer_state_info_di': {'table': 'dwd_sas_pty_customer_state_info_df', 'weight': '10'}
    , 'ods_ksa_misc_muster_trade_time_config_df': {'table': 'dwd_sas_trd_muster_trade_time_config_di', 'weight': '10'}
    , 'ods_ksa_userinfo_member_optional_stock_di': {'table': 'dwd_sas_trd_member_optional_stock_df', 'weight': '5'}
    , 'ods_ksa_crm_member_stock_withdraw_item_di': {'table': 'dwd_sas_agt_member_stock_withdraw_item_df', 'weight': '10'}
    , 'ods_ksa_userinfo_member_attribution_node_di': {'table': 'dwd_sas_chn_member_attribution_node_df', 'weight': '5'}
    , 'ods_ksa_crm_member_stock_withdraw_di': {'table': 'dwd_sas_agt_member_stock_withdraw_df', 'weight': '10'}
    , 'ods_ksa_member_member_di': {'table': 'dwd_sas_pty_member_df', 'weight': '10'}
    , 'ods_ksa_userinfo_member_oper_log_di': {'table': 'dwd_sas_trd_member_oper_log_di', 'weight': '5'}
    , 'ods_ksa_broker_account_owner_di': {'table': 'dwd_sas_pty_account_owner_di', 'weight': '10'}
    , 'ods_ksa_broker_account_owner_info_di': {'table': 'dwd_sas_pty_account_owner_info_di', 'weight': '10'}
    , 'ods_ksa_hq_day_data_di': {'table': 'dwd_sas_var_hk_hq_day_data_di', 'weight': '10'}
    , 'ods_ksa_us_hq_day_data_di': {'table': 'dwd_sas_var_us_hq_day_data_di', 'weight': '20'}
    , 'ods_ksa_hq_security_definition_df': {'table': 'dwd_sas_var_hk_security_definition_df', 'weight': '20'}
    , 'ods_ksa_us_hq_security_definition_df': {'table': 'dwd_sas_var_us_security_definition_df', 'weight': '20'}
    , 'ods_ksa_us_option_security_definition_di': {'table': 'dwd_sas_var_option_security_definition_df', 'weight': '20'}
    , 'ods_ksa_us_otc_hq_day_data_di': {'table': 'dwd_sas_var_us_otc_hq_day_data_di', 'weight': '20'}
    , 'ods_ksa_crm_member_stock_deposit_item_di': {'table': 'dwd_sas_agt_member_stock_deposit_item_df', 'weight': '5'}
    , 'ods_ksa_crm_member_stock_deposit_di': {'table': 'dwd_sas_agt_member_stock_deposit_df', 'weight': '5'}
    , 'ods_ksa_money_member_money_withdraw_di': {'table': 'dwd_sas_agt_member_money_withdraw_df', 'weight': '5'}
    , 'ods_ksa_money_member_money_deposit_di': {'table': 'dwd_sas_agt_member_money_deposit_df', 'weight': '5'}
    , 'ods_ksa_cif_customer_base_info_di': {'table': 'dwd_sas_pty_customer_base_info_df', 'weight': '10'}
    , 'ods_ksa_channel_market_channel_org_df': {'table': 'dwd_sas_chn_market_channel_org_df', 'weight': '5'}
    , 'ods_ksa_cif_customer_fund_account_di': {'table': 'dwd_sas_acc_customer_fund_account_df', 'weight': '10'}
    , 'ods_ksa_channel_market_channel_df': {'table': 'dwd_sas_pub_market_channel_df', 'weight': '10'}
    , 'ods_ksa_cif_customer_identity_info_di': {'table': 'dwd_sas_pty_customer_identity_info_df', 'weight': '10'}
}

sr_tables = ['dwd_sa_mkt_call_task_item_info_df','dwd_sas_chn_member_attribution_node_ad_df']
for first_table in conf_no_check.keys():
    second_table = conf_no_check.get(first_table)['table']
    priority_weight = conf_no_check.get(first_table)['weight']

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
        bash_command=f"sh {dwd_script_dir}/{second_table}.sh " + "{{ ds }}" + f" {curr_env}  {sync_type}")
    # 加个no_check节点，dag会美观一点
    if second_table in sr_tables:
        sync_task = BashOperator(
            task_id='SYNC-SR_%s' % (second_table),
            dag=dag,
            #         ding=[Developer.Seven.value],
            execution_timeout=timedelta(seconds=3600),
            bash_command=f" sh {sr_script_dir}/table/{second_table}.sh" + " {{ ds }} " + curr_env
        )
        start >> first_task >> second_task >> sync_task >> end
    else:
        start >> first_task >> second_task >> end

if __name__ == "__main__":
    dag.cli()
