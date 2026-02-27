#!/bin/bash
# -*- coding: utf-8 -*-

#执行日期
CLUSTER="$2"
EXECUTION_DATE=$1
START_DATE=`date -d "-3 day ${EXECUTION_DATE}" +'%Y-%m-%d'`
END_DATE="$3"

# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi
source ${airflow_home}/template/starrocks/starrocks.sh

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_data_msg_invite_touch_data_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="select msg_type,report_date,reach_total_cnt,reach_app_open_cnt,reach_open_account_cnt,reach_charge_cnt,reach_trade_cnt from sahm_ads.ads_sa_data_msg_invite_touch_data_di where ds>='${START_DATE}' and ds<='${END_DATE}' "

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_sa_data_msg_invite_touch_data_di where report_date >= '${START_DATE}' AND report_date <= '${END_DATE}' "

#执行加载
streamLoad
