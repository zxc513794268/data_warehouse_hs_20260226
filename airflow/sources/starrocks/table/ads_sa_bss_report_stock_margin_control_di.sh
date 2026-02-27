#!/bin/bash
# -*- coding: utf-8 -*-


#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 89号报表
HIVE_TBL="ads_sa_bss_report_stock_margin_control_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
# SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_bss_report_stock_margin_control_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="
init_date
,trade_date
,stock_account
,member_id
,client_id
,stock_code
,stock_name_en
,delivery_quantity
,settle_t2_share
,settle_t1_share
,current_quantity
,exchange_type
,deri_stock_code
,stock_type
,underlying_price
,exposure
,money_type
,last_price
,market_value
,option_type
,init_margin_amount
,keep_margin_amount
,short_sell_interest
,dividend_payable
,total_reduced_im
,total_reduced_mm
,position_status
"

# 执行前置SQL
PRE_SQL="delete from sahm_ads.ads_sa_bss_report_stock_margin_control_di where init_date = '$DT'"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
get_processed_presql_postsql
streamLoad


DT=$(date -d "yesterday $DT" +%Y-%m-%d)
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"
PRE_SQL="delete from sahm_ads.ads_sa_bss_report_stock_margin_control_di where init_date = '$DT'"
get_processed_presql_postsql
streamLoad