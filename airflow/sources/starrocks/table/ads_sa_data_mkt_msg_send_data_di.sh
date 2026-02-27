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
    START_DATE=$(date -d "${END_DATE} -7 day" +%Y-%m-%d)
fi

# startrocks库名
SR_DB="sahm_ads"
# startrocks表名
SR_TBL="ads_sa_data_mkt_msg_send_data_di"

# hive库名
HIVE_DB="sahm_ads"
# hive表名
HIVE_TBL="ads_sa_data_mkt_msg_send_data_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
init_date
,comm_type
,comm_sub_type
,biz_type
,msg_template_id
,msg_task_id
,task_name
,send_option
,total_count
,success_count
,status
,do_send_time
,created_date
,updated_date
,source_table_name
from ${HIVE_DB}.${HIVE_TBL}
where ds >= '${START_DATE}'
and ds <='${END_DATE}'
"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.${SR_TBL} where init_date >= '${START_DATE}' and init_date <='${END_DATE}'"

#执行加载
streamLoad
