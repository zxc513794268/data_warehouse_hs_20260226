#!/bin/bash
# -*- coding: utf-8 -*-



#

#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 获客历史情况表
HIVE_TBL="ads_sa_data_user_invite_data_his_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_data_user_invite_data_his_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="data_type,be_invited_way,report_date,reg_cnt,open_sa_cnt,open_us_cnt,open_cnt,assets_in_cnt,trade_cnt,reg_turn_sa_ratio,reg_turn_us_ratio,reg_turn_open_ratio,reg_turn_deposit_ratio,reg_turn_trade_ratio"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_sa_data_user_invite_data_his_di where report_date = '$DT'"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
