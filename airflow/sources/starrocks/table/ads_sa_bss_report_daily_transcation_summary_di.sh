#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期,变量必须为DT(get_last_trade_date调用)
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_daily_transcation_summary_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_daily_transcation_summary_di"


EXECUTION_DATE=$DT

#调用函数获取SA上一个交易日
get_last_trade_date
last_sa_trade_date=${last_trade_date}

# 导入startrocks列
QUERY_SQL="
select
init_date
,market
,stock_type
,money_type
,account_status
,client_type
,entrust_bs
,broker
,gross_amount
,accrued_interest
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
,net_amount
,gross_buy
,gross_sell
,bought
,sold
,trade_date
,settlement_date
,source_table
,created_time
,updated_time
,is_va_etf
,is_index_option
from ${HIVE_DB}.${HIVE_TBL}
where ds = '${last_sa_trade_date}' or ds='${EXECUTION_DATE}'
"

#使用WHERE子句对数据进行过滤[无需再加where字符串]
#SR_WHERE=""

# 执行前置SQL
#PRE_SQL="delete from ads_bss_report_daily_transcation_summary_di where init_date = '$DT'"
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where init_date in ('${last_sa_trade_date}','${EXECUTION_DATE}')"

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"
#executeSql "${par_SQL}"

#执行加载
get_processed_presql_postsql
streamLoad

