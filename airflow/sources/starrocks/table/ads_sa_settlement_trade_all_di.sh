#!/bin/bash
# -*- coding: utf-8 -*-

#需要传入两个参数,起始日期、环境变量

CLUSTER="$2"
source ${airflow_home}/template/starrocks/starrocks.sh

DT=$1
EXECUTION_DATE=$DT
#调用函数获取SA上一个交易日
get_last_trade_date
beginDate=${last_trade_date}

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_settlement_trade_all_di"


#HIVE表是否是分区表 -- 传入IN_FILE参数时不需要填写下面参数
IS_PARTITION=Ture
PARTITION_BY=""

# 导入startrocks库名
SR_DB="${sr_db_ads}"


# 导入startrocks表名
SR_TBL="ads_settlement_trade_all_di"

# 查询hive表的SQL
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
from ${HIVE_DB}.${HIVE_TBL}
where ds in ('${beginDate}','${EXECUTION_DATE}')
"
PRE_SQL="delete from  ${SR_DB}.${SR_TBL} where statement_date in ('$beginDate','$EXECUTION_DATE') and statement_type = 1"

#执行加载
streamLoad
