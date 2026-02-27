#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_settlement_stock_holding_qi"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_settlement_stock_holding_di"

# 导入startrocks列
QUERY_SQL="
SELECT
  capital_account,
  member_id ,
  statement_date,
  init_date,
  client_id,
  statement_type,
  exchange_type,
  account_category,
  stock_code,
  stock_status,
  stock_name,
  stock_name_en,
  stock_type,
  current_share,
  money_type,
  last_price,
  init_margin_ratio,
  short_selling_margin_freeze_ratio,
  short_selling_margin_freeze_amount,
  init_short_margin_ratio,
  init_margin_amount,
  short_interest_rate,
  market_value,
  marginable_value,
  summary_market_value_local,
  summary_margin_value_local,
  created_time,
  item_type,
  funds_account
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds = '$DT'
AND member_id is not null and capital_account is not null and exchange_type is not null and account_category is not null
"

# 判断导入表是否存在
checkTable

#创建分区SQL
#分区边界，左闭右开
cday=`date -d "$DT" +%Y-01-01`
nday=`date -d "$DT + 1 year" +%Y-01-01`
pname=p`date -d "$DT" +%Y`

#创建分区SQL
par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"
#执行数据导入前，执行对应时间分区创建SQL
echo "创建分区sql:${par_SQL}"
executeSql "${par_SQL}"
#使用WHERE子句对数据进行过滤[无需再加where字符串]
SR_WHERE=""

# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.ads_settlement_stock_holding_di where init_date = '$DT' and statement_type=3"

#CHECH_PATH="True"
#
##检查s3路径
#checkS3Path

#执行加载
streamLoad
