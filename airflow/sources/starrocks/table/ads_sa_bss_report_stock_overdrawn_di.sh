#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
DTN=`date -d $DT '+%Y%m%d'`

date_pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}$"

startDate=$DT
echo "导数开始日期:${1}"
if [ -z "$3"  ];then
  endDate=$1
  echo "导数结束日期:"$endDate
elif [[ ! $3 =~ $date_pattern ]] || [ "$1" \> "$3" ];then
  echo "第三个参数为结束日期,当前错误为${3}非日期格式(如2023-10-10)或小于开始日期${1},重新确认!!!!"
  exit 1
else
  endDate=$3
  echo "导数结束日期:${3}"
fi

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 20号报表
HIVE_TBL="ads_sa_bss_report_stock_overdrawn_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_stock_overdrawn_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
SELECT
 init_date
,client_id
,fund_account
,account_owner_id
,english_name
,stock_type
,client_type
,market
,money_type
,account_status
,stock_code
,stock_name_en
,net_qty_on_hand
,settle_t1_share
,settle_t2_share
,settle_tn_share
,quantity_on_hand
,last_tran_date
,closing_price
,net_qty_market_value
,short_sell_status
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds>='${startDate}' and ds<='${endDate}'
"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_bss_report_stock_overdrawn_di where init_date>='${startDate}' and init_date<='${endDate}'"

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
get_processed_presql_postsql
streamLoad
