#!/bin/bash
# -*- coding: utf-8 -*-



#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
month=`date -d $DT '+%Y%m'`

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 13/88-号报表-卖空罚息流水
HIVE_TBL="ads_sa_bss_report_interest_income_summary_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_interest_income_summary_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="init_date,report_date,money_type,client_id,confirm_date,transaction_code,market,trade_date,value_date,account_owner_id,account_asset_id,base_money_account_id,english_name,chinese_name,account_category,account_status,org_type,dr_amount,cr_amount,narrative,transfer_biz_type,biz_code,occur_time,target_market_ccy,target_market_ccy_rate,created_by,updated_by,created_time,updated_time"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.ads_bss_report_interest_income_summary_di where report_date = $month"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
