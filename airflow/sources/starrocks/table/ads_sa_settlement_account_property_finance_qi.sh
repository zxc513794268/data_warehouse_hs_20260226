#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_settlement_account_property_finance_qi"

# S3数据路径
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_settlement_account_property_finance_di"

# 导入startrocks列
QUERY_SQL="
SELECT
init_date,
  statement_date,
  member_id ,
 statement_type,
  client_id,
     capital_account,
  settled_balance,
  unsettled_balance,
  credit_limit,
  credit_limit_local,
  financing_type,
  maturity_date,
  hk_investment,
  local_investment,
  us_investment,
  total_investment,
  total_balance,
  marginable_value,
  net_equity,
  total_investment_percent,
  hk_investment_percent,
  local_investment_percent,
  us_investment_percent,
  settled_balance_percent,
  hk_settled_balance_percent,
  us_settled_balance_percent,
  local_settled_balance_percent,
  hk_to_local_rate,
  us_to_local_rate,
  hk_settled_balance,
  us_settled_balance,
  local_settled_balance,
  hk_settled_balance_local,
  us_settled_balance_local,
  margin_call,
  settled_trades_equ,
  unsettled_trades_equ,
  total_mrmv,
  settled_balance_person,
  hk_settled_balance_person,
  us_settled_balance_person,
  local_settled_balance_person,
  hk_settled_balance_local_person,
  us_settled_balance_local_person,
  hk_investment_person,
  local_investment_person,
  us_investment_person,
  total_investment_person,
  total_balance_person,
  created_time,
  updated_time,
  fund_investment,
  fund_investment_person,
  fund_investment_percent,
  last_balance_person,
  last_settled_balance_person,
  last_hk_settled_balance_person,
  last_us_settled_balance_person,
  last_local_settled_balance_person,
  last_investment_person,
  last_hk_investment_person,
  last_local_investment_person,
  last_us_investment_person,
  last_fund_investment_person,
  cashmovement_total_person
from ${HIVE_DB}.${HIVE_TBL}
where ds='${DT}'
and member_id is not null and capital_account is not null
"

#使用WHERE子句对数据进行过滤[无需再加where字符串]
SR_WHERE=""
#分区边界，左闭右开
cday=`date -d "$DT" +%Y-%m-%d`
nday=`date -d "$DT + 1 day" +%Y-%m-%d`
pname=p`date -d "$DT" +%Y%m%d`
#创建分区SQL
par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'false');ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'true');"

#执行数据导入前，执行对应时间分区创建SQL
echo "创建分区sql:${par_SQL}"
executeSql "${par_SQL}"
# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where init_date = '$DT' and statement_type=3"

CHECH_PATH="True"

#检查s3路径
checkS3Path

#执行加载
streamLoad
