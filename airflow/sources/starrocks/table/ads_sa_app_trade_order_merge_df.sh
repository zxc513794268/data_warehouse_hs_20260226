#!/bin/bash
# -*- coding: utf-8 -*-
source ${airflow_home}/template/starrocks/starrocks.sh

#执行日期
DT=$1
CLUSTER="$2"

# Hive库名
HIVE_DB="sahm_ads"
# Hive表名
HIVE_TBL="ads_sa_app_trade_order_merge_df"

# startrocks库名
SR_DB="sahm_ads"
# starrocks表名
SR_TBL="ads_sa_app_trade_order_merge_df"

# 导入startrocks列  # Starrocks是通过这个属性名获取数据的
QUERY_SQL="
select
fund_account
,market
,stock_code
,unique_idx
,init_date
,app_status
,last_updated
,account_owner_id
,stock_name
,entrust_side
,trade_status
,entrust_date
,entrust_time
,entrust_quantity
,entrust_price
,trade_quantity
,trade_price
,success_amount
,trade_date
,stock_type
,price_entrust_limit
,time_in_force
,expire_day
,arabic_name
,arabic_abbr_name
,order_created_time
,order_updated_time
,transact_time
,order_id
,display_size
,contract_size
,expire_date
,trade_platform
,reject_code
,reject_param
,from_source_id
,from_source_type
,from_source_sub_id
,cond_order_id
,user_id
,member_id
,market_code
,security_code
,security_name
,security_name_en
,security_name_trade_en
,security_name_tw
,security_name_ar
,security_name_ar_abbr
,data_type
,cond_type
,cond1_type
,cond1_track_type
,cond1_value
,cond1_price_type
,cond1_price
,cond2_type
,cond2_track_type
,cond2_value
,cond2_price_type
,cond2_price
,cond_and_or
,buy_or_sell
,volume
,high
,low
,cond_order_status
,start_time
,end_time
,create_time
,last_update_time
,entrust_no
,bss_entrust_result
,order_time
,order_price
,order_volume
,error_code
,feature
,operator_no
,op_remark
,cond_from
,profit_loss_id
,goal_security_code
,goal_market_code
,goal_security_name
,goal_security_name_en
,goal_security_name_trade_en
,goal_security_name_tw
,goal_security_name_ar
,goal_security_name_ar_abbr
,goal_data_type
,entrust_flag
,user_ip
,activation_value
,cond_channel
,basic_price_type
,basic_price
,relation_id
,nested_user_order_id
,order_type
,call_or_put
,validity
,create_price
,data_load_time
from ${HIVE_DB}.${HIVE_TBL}
"

#主键表无需数据量检测
isNumCheck=0

#执行加载任务
streamLoad