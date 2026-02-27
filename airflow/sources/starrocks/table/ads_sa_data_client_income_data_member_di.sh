#!/bin/bash
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称    : ads_sa_data_client_income_data_member_di.sh
# 程序版本    : V1.00
# 功能描述    : sahm_ads层开发脚本
# 执行频率    : 每天
# 参数描述    : 日期 YYYY-MM—DD
# @Author    : louzhu
# @Time      : 20240317
# 变更日志    :
#**************************************************************************************************



DT="$1"
CLUSTER="$2"
echo "DT:${DT} CLUSTER:${CLUSTER}"

source ${airflow_home}/template/starrocks/starrocks.sh
get_last_trade_date
echo "${DT}上一个交易日：${last_trade_date}"

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="ads_sa_data_client_income_data_member_di"

echo "处理后参数：START_DATE:${START_DATE} END_DATE:${END_DATE}"
# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="select init_date, trade_date,member_id, exchange_type, money_type, trade_fare0_stock, trade_farex_stock, trade_fare0_der, trade_farex_der, trade_fare0_other, trade_farex_other, stock_transfer_net_fee, stock_transfer_other_fee, penalty, short_penalty, total_income,total_income_act_sa,total_income_act_us_stock,total_income_act_us_option, created_by, updated_by, created_time, updated_time from sahm_ads.ads_sa_data_client_income_data_member_di where ds in ('${last_trade_date}','${DT}')"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_sa_data_client_income_data_member_di where init_date in ('${last_trade_date}','${DT}') "

#执行加载
get_processed_presql_postsql
streamLoad
