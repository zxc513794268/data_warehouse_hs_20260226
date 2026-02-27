#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
START_DATE="$1"
CLUSTER="$2"
END_DATE="$3"
SR_START_DATE=$(date -d "$START_DATE -7 days" +"%Y-%m-%d")

# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi

source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_user_profile_business_event_di"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
# IS_PARTITION=Ture
# PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_user_profile_business_event_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
    member_id
   ,event_date
   ,event_time
   ,event_name
   ,event_ccy
   ,event_market
   ,event_amount
   ,event_balance
   ,event_attributes
   ,created_by
   ,created_time
   ,updated_by
   ,updated_time
from ${HIVE_DB}.${HIVE_TBL}
where ds >= date_sub('${START_DATE}',15)
and ds <= '${END_DATE}'
and event_date>= date_sub('${START_DATE}',7)
and event_date<= '${END_DATE}'
and member_id is not null
"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.${SR_TBL} where event_date  >= '${SR_START_DATE}' and event_date  <= '${END_DATE}'"

#执行hive表数据导入前，确认文件是否存在
# CHECH_PATH='True'
# checkS3Path
isNumCheck=0
#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
