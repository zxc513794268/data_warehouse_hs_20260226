#!/bin/bash
# -*- coding: utf-8 -*-

source ${airflow_home}/template/starrocks/starrocks.sh

START_DATE="$1"
CLUSTER="$2"
END_DATE="$3"
# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_client_margin_call_history_di"

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_bss_report_client_margin_call_history_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="""
SELECT
init_date
,account_owner_id
,fund_account
,margin_call_amount_ccy
,sa_trade_status
,us_trade_status
,client_id
,sahm_no
,client_name
,client_type
,margin_call_amount
,risk_ratio
,deposit_amount
,deposit_remark
,transfer_in_stock_value
,transfer_in_stock_remark
,inner_deposit_amount
,inner_deposit_remark
,inner_transfer_stock_value
,inner_transfer_stock_remark
,margin_call_closeout_trd_amt
,margin_call_closeout_reduced_im
,force_closeout_trd_amt
,force_closeout_reduced_im
,force_closeout_trd_cnt
,stock_market_value
,mta
,margin_call_notification_time
,margin_call_notification_times
,scene_type
,created_time
,created_by
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE ds >= '${START_DATE}'
AND ds <= '${END_DATE}';
"""

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.${SR_TBL} where init_date >= '${START_DATE}' AND init_date <= '${END_DATE}'"

# 关闭同步数据量检测
isNumCheck=0

#执行加载
get_processed_presql_postsql
streamLoad
