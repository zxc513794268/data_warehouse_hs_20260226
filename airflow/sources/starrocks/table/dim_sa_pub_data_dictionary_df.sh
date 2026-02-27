#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_dim"

# Hive表名
HIVE_TBL="dim_sa_pub_data_dictionary_df"
# S3数据路径 eg:s3a://hsonedata-uat/batch/

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_dim}"
# 导入startrocks表名
SR_TBL="dim_sa_pub_data_dictionary_df"

# 导入startrocks列
QUERY_SQL="
SELECT
table_field
,enume_field_value
,module_source
,enume_field
,enume_field_comm
,source_db
,source_table
,enume_field_value_en
,enume_field_value_cn
,created_time
,updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
"

# 导入startrocks数据过滤条件
SR_WHERE=""

# SET命令:源文件不存在etl_date字段，使用set导入数据将源文件某一列按照函数进行转化
SR_SET=""

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"



# 执行前置SQL
PRE_SQL="TRUNCATE TABLE ${SR_DB}.${SR_TBL}"



#执行加载
streamLoad
