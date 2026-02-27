#!/bin/bash
# -*- coding: utf-8 -*-



#

#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 邀请人邀请统计表
HIVE_TBL="ads_sa_data_user_inviter_log_df"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/*"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=false
PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_data_user_inviter_log_df"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="inviter_be_invited,inviter_id,reg_num,open_cnt,assets_in_cnt,assets_in_standard"

# 执行前置SQL
PRE_SQL="truncate table ${SR_DB}.ads_sa_data_user_inviter_log_df"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
