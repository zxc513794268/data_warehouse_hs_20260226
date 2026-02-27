#!/bin/bash
# -*- coding: utf-8 -*-



#执行日期
START_DATE="$1"
CLUSTER="$2"
END_DATE="$3"

# END_DATE为空时，使用START_DATE
if [ -z "${END_DATE}" ]; then
    END_DATE=${START_DATE}
fi

source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_data_client_huoke_loss_di"

# 导入startrocks库名
SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="ads_sa_data_client_huoke_loss_di"

# 导入startrocks列
QUERY_SQL="
select
    init_date,
    day_loss_cnt,
    day_loss_amount,
    month_loss_cnt,
    month_loss_amount,
    add_day_loss_cnt,
    add_day_loss_amount,
    add_month_loss_cnt,
    add_month_loss_amount,
    created_time,
    updated_time
from ${HIVE_DB}.${HIVE_TBL}
where ds >= '${START_DATE}'
and ds <= '${END_DATE}'"

# 执行前置SQL
# PRE_SQL="delete from ${SR_DB}.${SR_TBL} where init_date >= '${START_DATE}' and init_date <= '${END_DATE}'"
# pre_sql为空会报错，因此需要手动添加POST_SQL
POST_SQL="select count(1) from ${SR_DB}.${SR_TBL} where init_date >= '${START_DATE}' and init_date <= '${END_DATE}'"

#执行hive表数据导入前，确认文件是否存在
# CHECH_PATH='True'
# checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
