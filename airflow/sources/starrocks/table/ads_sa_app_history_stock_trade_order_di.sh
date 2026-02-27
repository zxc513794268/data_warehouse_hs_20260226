#!/bin/bash
# -*- coding: utf-8 -*-
source ${airflow_home}/template/starrocks/starrocks.sh

# 查询hive表的SQL 全量同步
QUERY_SQL="select asset_account_id,entrust_date,trade_status,stock_code,init_date,account_owner_id,market,order_id,stock_name,entrust_side,entrust_time,entrust_quantity,entrust_price,trade_quantity,trade_price,success_amount,transact_time,trade_date,stock_type,price_entrust_limit,time_in_force,expire_day,arabic_name,arabic_abbr_name,display_size,contract_size,expire_date,created_time,updated_time,trade_platform,reject_code,reject_param from sahm_ads.ads_sa_app_history_stock_trade_order_di"

# 导入startrocks库名
SR_DB="${sr_db_ads}"
# 导入startrocks表名
SR_TBL="ads_sa_app_history_stock_trade_order_di"

# 执行前置SQL 全量同步 truncate
PRE_SQL="truncate table ${SR_DB}.ads_sa_app_history_stock_trade_order_di"


#执行加载
streamLoad
