#!/bin/bash
# -*- coding: utf-8 -*-
DT=$1
#需要传入日期和环境变量
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_data_money_deposit_df"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_data_money_deposit_df"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL=" init_date
         ,first_deposit_account
         ,first_deposit_suss_account
         ,first_deposit_suss_rate
         ,deposit_count
         ,deposit_account_count
         ,deposit_suss_count
         ,deposit_account_suss_count
         ,deposit_suss_count_rate
         ,deposit_suss_account_avg
         ,deposit_unsuss_count
         ,deposit_account_unsuss_count
         ,deposit_unsuss_account_avg"

# 执行前置SQL
#PRE_SQL="delete from ads_data_money_deposit_df"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path
isNumCheck=0
#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad