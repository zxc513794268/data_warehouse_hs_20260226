#!/bin/bash
# -*- coding: utf-8 -*-

START_DATE="$1"
CLUSTER="$2"
END_DATE="$3"
echo "START_DATE:${START_DATE} CLUSTER:${CLUSTER} END_DATE:${END_DATE}"
# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi

source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_dws"
# Hive表名
HIVE_TBL="dws_sas_pub_user_first_data_df"

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="${sr_db_dws}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名 不是redo表
SR_TBL="dws_sas_pub_user_first_data_df"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
SELECT
  member_id,
  hs_no,
  client_id,
  account_owner_id,
  status,
  login_date,
  login_time,
  reg_date,
  reg_time,
  open_date,
  open_time,
  deposit_date,
  deposit_time,
  deposit_balance,
  deposit_balance_day,
  deposit_out_date,
  deposit_out_time,
  deposit_out_balance,
  deposit_out_balance_day,
  stock_in_date,
  stock_in_time,
  stock_in_balance,
  stock_in_balance_day,
  stock_out_date,
  stock_out_time,
  stock_out_balance,
  stock_out_balance_day,
  assets_in_date,
  assets_in_time,
  assets_in_balance,
  assets_in_balance_day,
  assets_out_date,
  assets_out_time,
  assets_out_balance,
  assets_out_balance_day,
  first_balance_date,
  trade_date,
  business_time,
  trade_balance,
  trade_balance_day,
  first_balance_date_us,
  first_trade_date_us,
  first_trade_time_us,
  first_trade_amount_us,
  first_trade_commission_us,
  first_trade_income_us,
  first_balance_date_sa,
  first_trade_date_sa,
  first_trade_time_sa,
  first_trade_amount_sa,
  first_trade_commission_sa,
  first_trade_income_sa,
  account_date_hk,
  account_time_hk,
  account_date_sa,
  account_time_sa,
  account_date_us,
  account_time_us,
  created_time,
  updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
"

# 执行前置SQL
PRE_SQL="truncate table ${SR_DB}.${SR_TBL}"

#执行加载
streamLoad
