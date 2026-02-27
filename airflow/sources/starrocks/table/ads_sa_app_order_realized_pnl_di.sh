#!/bin/bash
# -*- coding: utf-8 -*-
#ads_sa_app_order_realized_pnl_di数据同步脚本
source ${airflow_home}/template/starrocks/starrocks.sh
#执行日期
DT=$1
CLUSTER="$2"


date_pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
startDate=$DT
if [ -z "$3"  ];then
  get_last_trade_date
  get_last_trade_date_us
  last_trade_date_sa=${last_trade_date}
  last_trade_date_us=${last_trade_date_us}
  echo "沙股上一交易日:${last_trade_date_sa},美股上一交易日:${last_trade_date_us}"
  #比较last_trade_date_sa和last_trade_date_us选择最小的日期赋值startDate
  if [[ "$last_trade_date_sa" < "$last_trade_date_us" ]]; then
    startDate="$last_trade_date_sa"
  else
    startDate="$last_trade_date_us"
  fi
  echo "导数开始日期:${startDate}"
  endDate=$DT
  echo "导数结束日期:"$endDate
elif [[ ! $3 =~ $date_pattern ]] || [ "$1" \> "$3" ];then
  echo "第三个参数为结束日期,当前错误为${3}非日期格式(如2023-10-10)或小于开始日期${1},重新确认!!!!"
  exit 1
else
  endDate=$3
  echo "导数开始日期:${startDate}"
  echo "导数结束日期:${3}"
fi
#根据日期判断并创建分区
#分区边界，左闭右开
#cday=`date -d "$DT" +%Y-01-01`
#nday=`date -d "$DT + 1 year" +%Y-01-01`
#pname=p`date -d "$DT" +%Y`

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_app_order_realized_pnl_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_app_order_realized_pnl_di"

# 导入startrocks列
QUERY_SQL="
SELECT
  order_id,
  exchange_type,
  init_date,
  asset_account_id,
  account_owner_id,
  client_id,
  member_id,
  hs_no,
  fund_account,
  money_type,
  order_status,
  is_wearing,
  entrust_bs,
  st_trade_date,
  ed_trade_date,
  stock_code,
  stock_name,
  stock_type,
  stock_name_sa,
  stock_name_en,
  quantity,
  amount,
  order_fee,
  proceeds,
  cost_change,
  realized_pnl,
  include_close,
  created_time,
  updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds>='${startDate}' and ds<='${endDate}'
"

# 判断导入表是否存在
checkTable


# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"

# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.${SR_TBL}  where init_date>='${startDate}' and init_date<='${endDate}'"

# 插入任务完成标识
AFT_SQL="insert into sahm_ads.ads_task_finish_result_df(init_date, task_name, finish_status,market) values('${endDate}', 'app_orderid_pnl', 1,10)"



#执行加载
streamLoad

# 执行AFT_SQL
executeSql "${AFT_SQL}"