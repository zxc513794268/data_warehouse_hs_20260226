#!/bin/bash
# -*- coding: utf-8 -*-

#需要传入日期和环境变量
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
  new_EXECUTION_DATE=$(date -d "$EXECUTION_DATE" +%Y%m%d)
  new_last_sa_trade_date=$(date -d "$last_sa_trade_date" +%Y%m%d)
  echo "导数结束日期:${new_EXECUTION_DATE}"
  SRWhere="report_date in (${new_last_sa_trade_date},${new_EXECUTION_DATE})"
elif [[ ! $3 =~ $date_pattern ]] || [ "$1" \> "$3" ];then
  echo "第三个参数为结束日期,当前错误为${3}非日期格式(如2023-10-10)或小于开始日期${1},重新确认!!!!"
  exit 1
else
  startDate=$DT
  echo "导数起始日期:${1}"
  endDate=$3
  echo "导数结束日期:${3}"
  HiveWhere="ds >= '${startDate}' and ds<='${endDate}'"
  new_startDate=$(date -d "$startDate" +%Y%m%d)
  new_endDate=$(date -d "$endDate" +%Y%m%d)
  SRWhere="report_date>=${new_startDate} and report_date<=${new_endDate}"
fi

#调用函数获取SA上一个交易日
#get_last_trade_date
#last_sa_trade_date=${last_trade_date}

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_transaction_enquiry_di"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_transaction_enquiry_di"

# 导入startrocks列
QUERY_SQL="
select
report_date
,trade_date
,sett_date
,ref_no
,client_id
,client_status
,org_flag
,fund_account
,client_code
,english_name
,b_s
,shortsell
,total_quantity
,average_price
,stock_code
,stock_name
,stock_type
,money_type
,market
,settle_category
,amount
,total_cost
,settle_amount
,adviser_account
,ibond_interest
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
,price_detail
,assignment
,trade_match_id_from_party
,trade_platform
,rectified_type
,product
,created_by
,updated_by
,created_time
,updated_time
,is_va_etf
FROM  ${HIVE_DB}.${HIVE_TBL}
where ${HiveWhere}
"

# 执行前置SQL
#PRE_SQL="delete from ads_bss_report_daily_transcation_summary_di where init_date = '$DT'"
#PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where report_date in ('${last_sa_trade_date}','${EXECUTION_DATE}')"
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where $SRWhere "

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"
#executeSql "${par_SQL}"

#执行加载
streamLoad
