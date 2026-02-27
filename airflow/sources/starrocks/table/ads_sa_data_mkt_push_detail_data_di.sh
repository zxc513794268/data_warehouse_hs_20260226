#!/bin/bash
# -*- coding: utf-8 -*-

source ${airflow_home}/template/starrocks/starrocks.sh

EXECUTION_DATE=$1
CLUSTER=$2
START_DATE=$1
END_DATE=$3
# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
    START_DATE=$(date -d "${END_DATE} -10 day" +%Y-%m-%d)
fi

# startrocks库名
SR_DB="sahm_ads"
# startrocks表名
SR_TBL="ads_sa_data_mkt_push_detail_data_di"

# hive库名
HIVE_DB="sahm_ads"
# hive表名
HIVE_TBL="ads_sa_data_mkt_push_detail_data_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
init_date
,member_id
,message_template_id
,biz_type
,task_name
,comm_type
,delivery_date
,open_date
,app_login_date
,open_us_account_date
,open_sa_account_date
,first_asset_in_date
,first_trade_date
,created_by
,updated_by
,created_time
,updated_time
,msg_task_id
from ${HIVE_DB}.${HIVE_TBL}
where ds >= '${START_DATE}'
and ds <='${END_DATE}'
"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.${SR_TBL} where init_date >= '${START_DATE}' and init_date <='${END_DATE}'"

#执行加载
get_processed_presql_postsql
streamLoad
