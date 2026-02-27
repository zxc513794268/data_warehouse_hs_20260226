#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_dim"
# Hive表名 89号报表
HIVE_TBL="dim_sa_pub_settle_exchange_rate_df"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=False
PARTITION_BY=""

# 导入startrocks库名
# SR_DB="${sr_db_ads}"
SR_DB="${sr_db_dim}"

# 导入startrocks表名
SR_TBL="dim_sa_pub_settle_exchange_rate_df"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
id
,origin_currency
,dest_currency
,balance_log_date
,from_source_id
,exchange_rate_type
,origin_money_type
,dest_money_type
,rate
,calculate_method
,begin_date
,end_date
,data_status
,data_source
,create_time
,update_time
FROM ${HIVE_DB}.${HIVE_TBL}
where calculate_method = 0
"

# 执行前置SQL
PRE_SQL="truncate table ${SR_DB}.${SR_TBL}"
isNumCheck=0

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
