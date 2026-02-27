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
HIVE_TBL="ads_sa_data_member_coupon_detail_df"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
# IS_PARTITION=Ture
# PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_data_member_coupon_detail_df"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
id
,exchange_type
,member_id
,hs_no
,coupon_template_id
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
,activity_id
,mission_set_id
,mission_set_expired
,exchanged_time
,credited
,arrival_time
,remark
,exchange_stock_code
,coupon_template_name
,mission_set_name
,stock_num
,created_by
,updated_by
,created_time
,updated_time
from  ${HIVE_DB}.${HIVE_TBL}
"

# 执行前置SQL
PRE_SQL="truncate table ${SR_DB}.${SR_TBL}"

#执行hive表数据导入前，确认文件是否存在
# CHECH_PATH='True'
# checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
