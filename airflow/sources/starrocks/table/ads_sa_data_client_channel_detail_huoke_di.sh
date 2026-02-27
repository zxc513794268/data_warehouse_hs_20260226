#!/bin/bash
# -*- coding: utf-8 -*-
#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

EXECUTION_DATE=$DT
#调用函数获取SA上一个交易日
get_last_trade_date_us
beginDate=${last_trade_date_us}
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_data_client_channel_detail_huoke_di"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
# SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_sa_data_client_channel_detail_huoke_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
init_date ,
member_id ,
is_reg ,
is_first_reg ,
is_open ,
is_first_open,
is_sa_open ,
is_sa_first_open ,
is_us_open ,
is_us_first_open ,
is_assets    ,
is_us_assets    ,
is_sa_assets   ,
is_first_assets  ,
is_sa_first_assets ,
is_us_first_assets,
assets_balance,
us_assets_balance,
sa_assets_balance,
first_assets_balance,
us_first_assets_balance,
sa_first_assets_balance,
is_deposit,
is_us_deposit,
is_sa_deposit,
is_first_deposit,
is_sa_first_deposit ,
is_us_first_deposit,
deposit_balance,
us_deposit_balance,
sa_deposit_balance,
first_deposit_balance,
us_first_deposit_balance,
sa_first_deposit_balance,
is_trans ,
is_us_trans,
is_sa_trans,
is_first_trans,
is_us_first_trans,
is_sa_first_trans,
trans_balance,
us_trans_balance,
sa_trans_balance,
first_trans_balance,
us_first_trans_balance,
sa_first_trans_balance,
is_trade,
is_us_trade,
is_sa_trade,
is_first_trade,
is_us_first_trade ,
is_sa_first_trade ,
trade_balance,
us_trade_balance,
sa_trade_balance ,
first_trade_balance ,
us_first_trade_balance ,
sa_first_trade_balance ,
is_pi,
created_time
from ${HIVE_DB}.${HIVE_TBL}
where ds >='${beginDate}' and ds<='${EXECUTION_DATE}'
"

# 执行前置SQL
PRE_SQL="delete from ${SR_DB}.${SR_TBL} where init_date >= '${beginDate}' and init_date<='${EXECUTION_DATE}'"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
get_processed_presql_postsql
streamLoad
