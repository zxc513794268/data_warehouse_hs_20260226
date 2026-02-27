#!/bin/bash
# -*- coding: utf-8 -*-



#

#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名 92号报表
HIVE_TBL="ads_sa_bss_report_option_holding_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_bss_report_option_holding_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="
report_date,
market,
stock_code,
client_id,
fund_account,
market_price,
client_name,
account_status,
nationality,
money_account_category,
money_type,
position_status,
holding,
underdue,
net_holding,
current_quantity,
unavailability,
available,
notional_amount,
net_market_value,
custodian,
sub_custodian,
trade_platform,
wht_rate,
custodian_account_number,
init_margin,
average_cost,
mtm_profit,
created_by,
updated_by,
created_time,
updated_time,
report_uuid,
product_type
"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.${SR_TBL} where report_date = '${DT}' "

#执行hive表数据导入前，确认文件是否存在
CHECH_PATH='True'
checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
get_processed_presql_postsql
streamLoad
