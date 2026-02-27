#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_data_sensors_active_summary_di"
# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_data_sensors_active_summary_di"

# 导入startrocks列
SR_COL="
init_date
,device_cnt
,device_add
,visit_device_cnt
,visit_device_ratio
,user_cnt
,user_add
,active_user_ratio
,created_by
,updated_by
,created_time
,updated_time
"

# 判断导入表是否存在
checkTable

# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.${SR_TBL}  where init_date='${DT}'"


#执行加载
streamLoad
