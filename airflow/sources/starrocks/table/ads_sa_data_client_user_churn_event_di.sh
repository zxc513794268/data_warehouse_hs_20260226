#!/bin/bash
# -*- coding: utf-8 -*-

source ${airflow_home}/template/starrocks/starrocks.sh

#执行日期
EXECUTION_DATE=$1
CLUSTER=$2
START_DATE=$1
END_DATE=$3
# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi



# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_data_client_user_churn_event_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
#IS_PARTITION=Ture
#PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_data_client_user_churn_event_di"

# 导入startrocks列
QUERY_SQL="
SELECT
        member_id
        ,ds
        ,sell_giftedstock_count
        ,last_assets_in_date
        ,last_trade_date
        ,his_traded_commission
        ,is_onlysell_giftedstock
        ,is_day_churn
        ,is_week_churn
        ,is_month_churn
        ,is_us_trade_inactive
        ,is_sa_trade_inactive
        ,is_all_trade_inactive
        ,is_us_trade_churn
        ,is_sa_trade_churn
        ,is_all_trade_churn
        ,is_first_time_day_churn
        ,is_first_time_week_churn
        ,is_first_time_month_churn
        ,is_first_time_us_trade_inactive
        ,is_first_time_sa_trade_inactive
        ,is_first_time_all_trade_inactive
        ,is_first_time_us_trade_churn
        ,is_first_time_sa_trade_churn
        ,is_first_time_all_trade_churn
        ,assets_in_balance_sar_current_day
        ,assets_in_balance_sar_current_week
        ,assets_in_balance_sar_current_month
        ,assets_out_balance_sar_current_day
        ,assets_out_balance_sar_current_week
        ,assets_out_balance_sar_current_month
        ,assets_in_times_current_day
        ,assets_in_times_current_week
        ,assets_in_times_current_month
        ,assets_out_times_current_day
        ,assets_out_times_current_week
        ,assets_out_times_current_month
        ,last_assets_out_assets_in_times
        ,last_assets_out_trade_count
        ,event_time
        ,first_date_of_this_week
        ,is_end_date_of_this_week
        ,is_end_date_of_this_month
        ,updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
where ds >= '${START_DATE}'
and ds <='${END_DATE}'
"

# 判断导入表是否存在
checkTable


#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"

# 执行前置SQL
POST_SQL="select count(1) from ${SR_DB}.${SR_TBL} where ds >= '${START_DATE}' and ds <= '${END_DATE}'"

#执行加载
streamLoad
