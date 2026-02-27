#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_data_member_invited_activity_data_df"
# S3数据路径 eg:s3a://hsonedata-uat/batch/
# IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
# IS_PARTITION=Ture
# PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_data_member_invited_activity_data_df"

# 导入startrocks列
QUERY_SQL="
SELECT
init_date
,member_id
,inviter_member_id
,source_type
,invited_node
,inviter_code
,source
,invited_reg_date
,created_by
,updated_by
,created_time
,updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
"

# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
# CHECH_PATH='True'
# checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"



# 执行前置SQL
PRE_SQL="TRUNCATE TABLE ${SR_DB}.${SR_TBL}"



#执行加载
streamLoad
