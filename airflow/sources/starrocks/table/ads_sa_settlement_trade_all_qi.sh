#!/bin/bash
# -*- coding: utf-8 -*-





#执行日期
DT=$1
CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

pname=p`date -d "$DT" +%Y%m%d`
cday=`date -d "$DT" +%Y%m%d`
nday=`date -d "$DT + 1 day" +%Y%m%d`
# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_settlement_trade_all_qi"


# S3数据路径 eg:s3a://hsonedata-uat/batch/
#IN_FILE="${data_path}/$HIVE_DB/$HIVE_TBL/ds=$DT/*"



#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"

# 导入startrocks表名
SR_TBL="ads_settlement_trade_all_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
SELECT
member_id
,fund_account
,statement_date
,init_date
,data_type
,sequence_no
,client_id
,account_owner_id
,statement_type
,stock_code
,stock_name
,stock_name_en
,stock_type
,stock_plate
,money_type
,exchange_type
,entrust_bs
,entrust_way
,trade_exchange
,quantity
,price
,balance
,settle_balance
,sar_balance
,settle_date
,trade_date
,settlement_date
,money_settle_date
,holding_settle_date
,fare0
,fare1
,fare2
,fare3
,fare4
,fare5
,fare6
,fare7
,fare8
,fare9
,farex
,fare10
,delivery_method
,reference
,items
,transaction_type
,exchange_rate
,created_date
,updated_date
,funds_account
,item_type
,hs_no
,trade_time
,force_close
FROM ${HIVE_DB}.${HIVE_TBL}
where ds='${DT}'
"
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
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where init_date = '${DT}' and statement_type = 3"

#执行hive表数据导入前，确认文件是否存在
#CHECH_PATH='True'
#checkS3Path

#执行数据导入前，执行对应时间分区创建SQL
#par_SQL="ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'false');ALTER TABLE ${SR_DB}.${SR_TBL} ADD PARTITION IF NOT EXISTS ${pname} values[('${cday}'),('${nday}'));ALTER TABLE ${SR_DB}.${SR_TBL} SET ('dynamic_partition.enable' = 'true');"
#executeSql "${par_SQL}"

#执行加载
streamLoad
