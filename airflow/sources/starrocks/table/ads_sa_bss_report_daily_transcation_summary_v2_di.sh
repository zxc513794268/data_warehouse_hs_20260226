#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期,变量必须为DT(get_last_trade_date调用)
DT=$1
CLUSTER="$2"

source ${airflow_home}/template/starrocks/starrocks.sh

date_pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
#如果未传入第三个参数进行区间导数,则默认取SA上一个交易日
if [ -z "$3"  ];then
  EXECUTION_DATE=$DT

  #调用函数获取SA上一个交易日
  get_last_trade_date
  last_sa_trade_date=${last_trade_date}
  echo "SA上一个交易日:"+$last_sa_trade_date

  HiveWhere="ds = '${last_sa_trade_date}' or ds='${EXECUTION_DATE}'"
  SRWhere="init_date in ('${last_sa_trade_date}','${EXECUTION_DATE}')"
elif [[ ! $3 =~ $date_pattern ]] || [ "$1" \> "$3" ];then
  echo "第三个参数为结束日期,当前错误为${3}非日期格式(如2023-10-10)或小于开始日期${1},重新确认!!!!"
  exit 1
else
  startDate=$DT
  echo "导数起始日期:${1}"
  endDate=$3
  echo "导数结束日期:${3}"
  HiveWhere="ds >= '${startDate}' and ds<='${endDate}'"
  SRWhere="init_date>='${startDate}' and init_date<='${endDate}'"
fi


# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_daily_transcation_summary_v2_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_daily_transcation_summary_v2_di"

#EXECUTION_DATE=$DT
#
##调用函数获取SA上一个交易日
#get_last_trade_date
#last_sa_trade_date=${last_trade_date}

# 导入startrocks列
QUERY_SQL="
select
 init_date
,init_month
,market
,stock_type
,balance_log_date
,trade_date
,clear_date
,money_type
,account_status
,client_type
,entrust_bs
,broker
,gross_amount
,notional_amount
,net_interest_accrued
,broker_commission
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
,ae_rebate
,waved_charge
,net_income
,trade_num
,created_time
,updated_time
from ${HIVE_DB}.${HIVE_TBL}
where ${HiveWhere}
"

#使用WHERE子句对数据进行过滤[无需再加where字符串]
#SR_WHERE=""

# 执行前置SQL
#PRE_SQL="delete from ads_bss_report_daily_transcation_summary_di where init_date = '$DT'"
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where $SRWhere "

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"
#executeSql "${par_SQL}"

#执行加载
get_processed_presql_postsql
streamLoad
