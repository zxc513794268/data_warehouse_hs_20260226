#!/bin/bash
# -*- coding: utf-8 -*-




#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh
#curr_year=`date -d "$DT" "+%Y"`
#curr_month=`date -d "$DT" "+%m"`
#curr_quarter=`date -d "$DT" "+%q"`
#echo "current quarter:"$curr_quarter

#prev_year=${curr_year}
#prev_quarter=$((curr_quarter - 1))
#case "${curr_quarter}" in
#    1) prev_year=$((curr_year - 1)) ; prev_quarter=4 ;;
#esac

#echo "prev year:"${prev_year}
#echo "prev quarter:"${prev_quarter}

#res=${prev_year}"-0"${prev_quarter}
#echo ${res}

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_statement_client_cashmovement_qi"

# S3数据路径 eg:s3a://hsonedata-uat/batch/
IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"

#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
#SR_DB="${sr_db_ads}"
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_statement_client_cashmovement_qi"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
SR_COL="member_id,capital_account,statement_date,init_date,season_date,settlement_type,trade_date,reference,settle_date,client_id,account_owner_id,money_type,exchange_type,items,entrust_side,stock_code,stock_name,stock_name_en,stock_name_sa,total_quantity,average_price,debit_credit_amount,begin_cash_balance,cash_balance,local_begin_cash_balance,local_cash_balance,created_by,updated_by,created_time,updated_time,ds,items_sa"
#分区边界，左闭右开
cday=`date -d "$DT" +%Y-%m-%d`
nday=`date -d "$DT + 1 day" +%Y-%m-%d`
pname=p`date -d "$DT" +%Y%m%d`
#创建分区SQL
par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'false');ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'true');"

#执行数据导入前，执行对应时间分区创建SQL
echo "创建分区sql:${par_SQL}"
executeSql "${par_SQL}"
# 执行前置SQL
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where ds = '$DT'"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#executeSql "${par_SQL}"
#执行加载
streamLoad
