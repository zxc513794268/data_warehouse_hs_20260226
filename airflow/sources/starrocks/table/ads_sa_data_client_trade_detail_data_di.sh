#!/bin/bash
# -*- coding: utf-8 -*-

DT="$1"
CLUSTER="$2"

echo "DT:${DT} CLUSTER:${CLUSTER}"

source ${airflow_home}/template/starrocks/starrocks.sh
get_last_trade_date
echo "${DT}上一个交易日：${last_trade_date}"

# 导入startrocks库名 feature_sahm_ads 、sahm_ads
SR_DB="${sr_db_ads}"
echo "SR_DB:${SR_DB}"

# 导入startrocks表名
SR_TBL="ads_sa_data_client_trade_detail_data_di"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
SELECT  init_date
       ,member_id
       ,client_id
       ,fund_account
       ,money_type
       ,exchange_type
       ,sahm_no
       ,trade_date
       ,entrust_way
       ,entrust_bs
       ,stock_code
       ,security_code
       ,stock_name
       ,stock_name_en
       ,stock_name_short
       ,stock_type
       ,stock_plate
       ,deri_stock_code
       ,contract_size
       ,trade_balance
       ,trade_amount
       ,trade_cnt
       ,session_type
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
       ,fare10
       ,farex
       ,status
       ,created_by
       ,updated_by
       ,created_time
       ,updated_time
       ,product_type
FROM sahm_ads.ads_sa_data_client_trade_detail_data_di
where ds >= '${last_trade_date}'
and ds <= '${DT}'
"

# 执行前置SQL
#PRE_SQL="delete from ads_sa_data_client_trade_detail_data_di where init_date in ('${last_trade_date}' ,'${DT}')"
PRE_SQL="delete from ${SR_DB}.ads_sa_data_client_trade_detail_data_di where init_date >= '${last_trade_date}' and init_date <= '${DT}'"

#执行加载
get_processed_presql_postsql
streamLoad
