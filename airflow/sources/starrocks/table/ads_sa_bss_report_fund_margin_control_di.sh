#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 89号报表
HIVE_TBL="ads_sa_bss_report_fund_margin_control_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
# SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_bss_report_fund_margin_control_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="
init_date
,trade_date
,client_id
,fund_account
,money_type
,account_owner_id
,asset_account_id
,money_account_category
,mobile
,org_flag
,base_money_account_id
,english_name
,ae_code
,credit_limit
,trade_limit
,last_trade_date
,outstanding_bal
,market_value
,trading_amount
,long_market_value
,long_option_value
,short_market_value
,short_option_value
,short_stock_margin_keep_amount
,long_stock_margin_keep_amount
,long_option_margin_keep_amount
,short_option_margin_keep_amount
,exposure
,nav
,margin_init_amount
,margin_keep_amount
,margin_call
,margin_value
,risk_ratio
,mv
,days_of_outstanding_margin_call
,days_of_outstanding_call
,close_nature_days
,inflated_share
,forecasted_risk_ratio
,forecasted_loan
,forecasted_margin_call
,acc_int
,short_sell_int
,dividend_payable
,cash_shortfall
,total_reduced_im
,total_reduced_mm
,trade_date_t1
,credit_limit_t1
,trade_limit_t1
,last_trade_date_t1
,outstanding_bal_t1
,trading_amount_t1
,long_market_value_t1
,long_option_value_t1
,short_market_value_t1
,short_option_value_t1
,exposure_t1
,nav_t1
,margin_init_amount_t1
,margin_keep_amount_t1
,margin_call_t1
,margin_value_t1
,risk_ratio_t1
,mv_t1
,days_of_outstanding_margin_call_t1
,days_of_outstanding_call_t1
,close_nature_days_t1
,inflated_share_t1
,forecasted_risk_ratio_t1
,forecasted_loan_t1
,forecasted_margin_call_t1
,acc_int_t1
,short_sell_int_t1
,dividend_payable_t1
,cash_shortfall_t1
,total_reduced_im_t1
,total_reduced_mm_t1
,trade_date_t2
,credit_limit_t2
,trade_limit_t2
,last_trade_date_t2
,outstanding_bal_t2
,trading_amount_t2
,long_market_value_t2
,long_option_value_t2
,short_market_value_t2
,short_option_value_t2
,exposure_t2
,nav_t2
,margin_init_amount_t2
,margin_keep_amount_t2
,margin_call_t2
,margin_value_t2
,risk_ratio_t2
,mv_t2
,days_of_outstanding_margin_call_t2
,days_of_outstanding_call_t2
,close_nature_days_t2
,inflated_share_t2
,forecasted_risk_ratio_t2
,forecasted_loan_t2
,forecasted_margin_call_t2
,acc_int_t2
,short_sell_int_t2
,dividend_payable_t2
,cash_shortfall_t2
,total_reduced_im_t2
,total_reduced_mm_t2
,overdue_day
"

# 执行前置SQL
PRE_SQL="delete from sahm_ads.ads_sa_bss_report_fund_margin_control_di where init_date = '$DT'"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

driver_memory=2g
executor_memory=8g
deploy_mode=client
#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
get_processed_presql_postsql
streamLoad

DT=$(date -d "yesterday $DT" +%Y-%m-%d)
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
PRE_SQL="delete from sahm_ads.ads_sa_bss_report_fund_margin_control_di where init_date = '$DT'"
get_processed_presql_postsql
streamLoad