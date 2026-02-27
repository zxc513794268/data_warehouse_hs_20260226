#!/bin/bash
# -*- coding: utf-8 -*-

#source ${airflow_home}/conf/prod/variable.sh
source ${airflow_home}/template/starrocks/starrocks.sh

DT=$1
CLUSTER="$2"

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_data_mkt_coupon_usage_detail_di"

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="sahm_ads"
# 导入startrocks表名
SR_TBL="ads_sa_data_mkt_coupon_usage_detail_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="""
SELECT
init_date
,member_id
,id
,coupon_template_id
,activity_id
,exchange_type
,hs_no
,market_type
,coupon_type
,effective_way
,status
,begin_time
,end_time
,activated
,activated_time
,delay_days
,source_type
,source_id
,mission_set_id
,mission_set_expired
,exchanged_time
,credited
,arrival_time
,remark
,exchange_stock_code
,coupon_template_name
,mission_set_name
,ori_created_time
,ori_updated_time
,first_facilitate_trade_status
,first_facilitate_trade_balance
,first_facilitate_trade_income
,first_facilitate_trade_commission
,facilitate_trade_status
,facilitate_trade_balance
,facilitate_trade_income
,facilitate_trade_commission
,facilitate_trade_balance_30d
,facilitate_trade_income_30d
,facilitate_trade_commission_30d
,created_time
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds = '${DT}';
"""

# 关闭数据量检测
isNumCheck=0

#执行加载
streamLoad
