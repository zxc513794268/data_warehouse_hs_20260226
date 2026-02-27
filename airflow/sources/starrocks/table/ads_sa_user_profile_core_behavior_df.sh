#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"

# Hive表名
HIVE_TBL="ads_sa_user_profile_core_behavior_df"
# S3数据路径 eg:s3a://hsonedata-uat/batch/
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_user_profile_core_behavior_df"

# 导入startrocks列
QUERY_SQL="
SELECT
     member_id
    ,hs_no
    ,account_owner_id
    ,user_status
    ,is_signuped
    ,is_account_opened
    ,is_us_account_opened
    ,is_sa_account_opened
    ,is_first_deposit
    ,is_first_stock_transfer
    ,is_first_us_stock_transfer
    ,is_first_sa_stock_transfer
    ,is_first_trade
    ,is_first_sa_stock_trade
    ,is_first_us_stock_trade
    ,signup_time
    ,first_account_opening_time
    ,sa_stock_account_opening_time
    ,us_stock_account_opening_time
    ,first_deposit_time
    ,first_stock_transfer_time
    ,first_trade_time
    ,signup_to_first_account_opening_hours
    ,first_account_opening_to_first_deposit_hours
    ,first_deposit_to_first_trade_hours
    ,created_by
    ,updated_by
    ,created_time
    ,updated_time
FROM ${HIVE_DB}.${HIVE_TBL}
WHERE member_id is not null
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
