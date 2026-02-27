#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_dws"

# Hive表名
HIVE_TBL="dws_sas_pty_user_info_df"
# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_data_client_attribution_channel_channel_df"

# 导入startrocks列
QUERY_SQL="
SELECT
member_id
,bss_id as account_owner_id
,attribution_channel
,reg_channel
,reg_channel_name
,open_channel
,open_channel_name
,deposit_channel
,deposit_channel_name
,reg_attribution_channel
,reg_attribution_channel_name
,open_attribution_channel
,open_attribution_channel_name
,sa_open_attribution_channel
,sa_open_attribution_channel_name
,us_open_attribution_channel
,us_open_attribution_channel_name
,deposit_attribution_channel
,deposit_attribution_channel_name
,channel_district
,channel_department
,attribution_channel_name
,parent_id1
,parent_id1_name
,parent_id2
,parent_id2_name
,channel_type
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
