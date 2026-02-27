#!/bin/bash
# -*- coding: utf-8 -*-



#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 4-号报表-卖空罚息流水
HIVE_TBL="ads_sa_bss_report_cash_balance_summary_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_cash_balance_summary_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="report_date,agent,account_owner_id,account_asset_id,account_owner_code,account_asset_code,base_money_account_id,org_flag,main_flag,asset_status,
	account_owner_name,english_name,chinese_name,account_category,Product,money_type,currency_code_value,available_balance,settle_t1_amount,settle_t2_amount,settle_tn_amount,net_balance,payable,
	receivable,unclear_cheque,frozen_fund,credit_limit,market_value,long_market_value,short_market_value,fund_market_value,bond_market_value,net_equity,margin_value,
	features,margin_call,margin_call_penalty,margin_limit,short_sell_receivable,net_asset_value_int,margin_call_unify,margin_call_penalty_unify,otc_fund_ratio,
	created_by,updated_by,created_time,updated_time"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_bss_report_cash_balance_summary_di where report_date = '$DT'"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
get_processed_presql_postsql
streamLoad
