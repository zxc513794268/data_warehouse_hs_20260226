#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

EXECUTION_DATE=$DT

#调用函数获取SA上一个交易日
get_last_trade_date
last_sa_trade_date=${last_trade_date}
#根据日期判断并创建分区
#分区边界，左闭右开
#cday=`date -d "$DT" +%Y-01-01`
#nday=`date -d "$DT + 1 year" +%Y-01-01`
#pname=p`date -d "$DT" +%Y`

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_bss_report_settlement_and_overdue_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_bss_report_settlement_and_overdue_di"

# 导入startrocks列
QUERY_SQL="
SELECT
 business_date
,actual_settlement_date
,intent_settlement_date
,report_type
,actual_cancellation_date
,trade_date
,stock_code
,account_owner_id
,client_code
,trade_type
,asset_account_id
,fund_account
,sequence_no
,bss_success_id
,dvp_sequence_number
,settlement_code
,settlement_status
,money_type
,entrust_bs
,original_settlement_quantity
,original_settlement_amount
,original_settlement_net_amount
,estimated_settlement_quantity
,estimated_settlement_amount
,estimated_settlement_net_amount
,actual_settlement_quantity
,actual_settlement_amount
,actual_settlement_net_amount
,unsettled_quantity
,unsettled_amount
,unsettled_net_amount
,total_settle_quantity
,total_settle_amount
,total_settle_net_amount
,total_settle_fee_amount
,fare0
,fare1
,fare2
,fare3
,fare4
,fare5
,fare6
,fare7
,fare8
,fare9
,farex
,farey
,created_by
,updated_by
,created_time
,updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
where ds = '${last_sa_trade_date}' or ds='${EXECUTION_DATE}'
"

# 判断导入表是否存在
checkTable

#创建分区SQL
#par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"


# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path



# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.${SR_TBL}  where business_date in ('${last_sa_trade_date}','${EXECUTION_DATE}')"



#执行加载
get_processed_presql_postsql
streamLoad
