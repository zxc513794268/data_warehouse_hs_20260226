#!/bin/bash
# -*- coding: utf-8 -*-

#需要传入日期和环境变量
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_bss_report_success_trade_detail_di"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_bss_report_success_trade_detail_di"

EXECUTION_DATE=$DT

#调用函数获取SA上一个交易日
get_last_trade_date
last_sa_trade_date=${last_trade_date}

# 导入startrocks列
QUERY_SQL="
SELECT
init_date,
fund_account,
stock_code,
order_id,
success_entrust_id,
report_date,
trade_date,
stock_type ,
market,
client_id,
english_name,
adviser_code,
broker_seat_no,
opp_seat_no,
stock_name,
entrust_bs,
entrust_price,
entrust_quantity,
quantity,
price,
entrust_prop,
entrust_way,
account_executive,
transact_time,
create_time,
short_sell,
trade_platform,
asset_status,
before_and_after_support
from ${HIVE_DB}.${HIVE_TBL}
where ds = '${last_sa_trade_date}' or ds='${EXECUTION_DATE}'
"


#使用WHERE子句对数据进行过滤[无需再加where字符串]
#SR_WHERE=""

# 执行前置SQL
#PRE_SQL="delete from ads_bss_report_daily_transcation_summary_di where init_date = '$DT'"
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where init_date in ('${last_sa_trade_date}','${EXECUTION_DATE}')"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));"
#executeSql "${par_SQL}"

#执行加载
get_processed_presql_postsql
streamLoad
