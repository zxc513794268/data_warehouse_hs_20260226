#!/bin/bash
# -*- coding: utf-8 -*-

#



#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
#创建分区SQL
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_branch_holding_detail_pat_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
# IN_FILE="s3a://sa-hs-onedata-feature/batch/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
# SR_DB="sahm_feature_ads"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_branch_holding_detail_pat_di"

# 导入startrocks列
SR_COL="
balance_log_date
,account_owner_id
,asset_account_id
,stock_code
,market
,currency
,id
,report_date
,fund_account
,trade_date
,client_name
,wht_rate
,client_category
,stock_name
,stock_type
,account_status
,current_share
,holding
,underdue
,net_holding
,unavailability
,available
,market_price
,net_stock_market_value
,stock_market_value
,fx_rate
,custodian_id
,custodian
,sub_custodian
,trade_platform
,suspend_status
,shortable
,inflated_share
,statement_category
,branch_id
,account_number
"

#使用WHERE子句对数据进行过滤[无需再加where字符串]
#SR_WHERE="member_id is not null"

#检查s3路径
CHECH_PATH="True"
checkS3Path

#执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_bss_report_branch_holding_detail_pat_di where balance_log_date = '${DT}'"



#执行加载
get_processed_presql_postsql
streamLoad
