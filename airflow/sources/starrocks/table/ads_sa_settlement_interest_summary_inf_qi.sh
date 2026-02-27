#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_settlement_interest_summary_inf_qi"

# S3数据路径
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_settlement_interest_summary_inf_di"

# 导入startrocks列
SR_COL="
  capital_account,
  member_id ,
  statement_date,
init_date,
  statement_type,
  client_id,
  ccy,
  day_margin_interest_expense,
  day_short_selling_interest_expense,
  accumulated_margin_interest_expense,
  accumulated_short_selling_interest_expense,
  interest_income,
  accumulated_interest_of_this_month,
  deposit_rate,
  loan_rate_below_margin,
  loan_rate_below_market,
  loan_rate_above_market
"

#使用WHERE子句对数据进行过滤[无需再加where字符串]
SR_WHERE="member_id is not null and capital_account is not null and client_id is not null "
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
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where init_date = '$DT' and statement_type=3 "

CHECH_PATH="True"

#检查s3路径
checkS3Path

#执行加载
streamLoad
