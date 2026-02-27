#!/bin/bash
# -*- coding: utf-8 -*-



#

#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 92号报表
HIVE_TBL="ads_sa_bss_report_stock_holding_risk_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_bss_report_stock_holding_risk_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="
report_date
,fund_account
,currency
,client_id
,client_name
,exchange_type
,stock_code
,stock_name
,stock_type
,industry
,market_capitalization
,closing_price
,quantity
,stock_market_value_sar
,stock_market_value_local
,margin_ratio
,marginable_value_sar
,marginable_value_local
,loan_amount_sar
,loan_amount_local
,ae_code
,created_by
,updated_by
,created_time
,updated_time
"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.${SR_TBL} where report_date = '${DT}' "

#执行hive表数据导入前，确认文件是否存在
# CHECH_PATH='True'
# checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
get_processed_presql_postsql
streamLoad
