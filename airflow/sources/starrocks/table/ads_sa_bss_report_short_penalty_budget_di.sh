#!/bin/bash
# -*- coding: utf-8 -*-





#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 89号报表
HIVE_TBL="ads_sa_bss_report_short_penalty_budget_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
# SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_short_penalty_budget_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="report_date,confirm_date,client_id,market,stock_code,money_type,trade_date,report_id,account_owner_id,account_asset_id,base_money_account_id,english_name,chinese_name,account_category,org_type,asset_status,auto_short_penalty,adjust_short_penalty,short_penalty,fx_hk_rate,stock_id,stock_name,stock_english_name,last_price,short_rate,holding_qty,penalty_calc_standard,calc_standard,created_by,updated_by,created_time,updated_time"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_bss_report_short_penalty_budget_di where report_date = '$DT'"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
get_processed_presql_postsql
streamLoad
