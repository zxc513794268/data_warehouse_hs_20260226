#!/usr/bin/python
# -*- coding: utf-8 -*-
## **************************************************************************
# ** Program Name          : dws_sas_trd_client_success_entrust_di.py
# ** Program Version       : V1.0.0
# ** Function Description  : dws层开发脚本
# ** Business Description  : 成交明细表
# ** Parameter Description :
# ** Execution Frequency   : day
# ** Author                : @phil
# ** Create Date           : 2023-03-08
# ** Data Source           :
# ** Log                   :
## **************************************************************************




from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime



def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("dws_sas_trd_client_success_entrust_di").enableHiveSupport().getOrCreate()



    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable

    last_date  = str(sys.argv[1])
    dwd='sahm_dwd'
    dws='sahm_dws'
    dim='sahm_dim'


    t_target = 'dws_sas_trd_client_success_entrust_di'
    dwd_sas_trd_all_security_success_entrust_di = 'dwd_sas_trd_all_security_success_entrust_di'
    dwd_sas_trd_us_security_success_entrust_di = 'dwd_sas_trd_us_security_success_entrust_di'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'
    dim_sa_pub_stock_basic_inf_df = 'dim_sa_pub_stock_basic_inf_df'
    last_trade_date = spark.sql(
        f"""select max(trade_date) as last_trade_date from {dim}.{t_dim_trade_date} where trade_date< '{last_date}' and sa_trade_status <> '0'""").select(
        "last_trade_date").rdd.max()[0]

    insert_sql = f"""
    INSERT OVERWRITE TABLE {dws}.{t_target} partition(ds)
    SELECT  a.id
           ,b.member_id
           ,b.hs_no
           ,a.client_id
           ,a.account_owner_id
           ,a.fund_account
           ,a.asset_account_id
           ,a.exchange_type
           ,a.currency
           ,a.from_source_id
           ,a.from_source_type
           ,a.execution_report_id
           ,a.stock_code
           ,a.stock_name
           ,a.stock_id
           ,a.price
           ,a.quantity
           ,a.amount
           ,a.entrust_price
           ,a.entrust_quantity
           ,a.order_id_to_party
           ,a.order_id_from_party
           ,a.entrust_side
           ,a.order_status
           ,a.cumulative_quantity
           ,a.transact_time
           ,a.verify_md5
           ,a.flag_bit
           ,a.features
           ,a.up_create_time
           ,a.up_update_time
           ,a.order_id
           ,a.entrust_id
           ,a.entrust_type
           ,a.money_type
           ,a.leaves_quantity
           ,a.contra_broker
           ,a.account_executive
           ,a.ae_user_id
           ,a.trade_date
           ,a.trade_match_id_from_party
           ,a.entrust_way
           ,a.trade_platform
           ,a.market
           ,a.exec_id
           ,a.clear_date
           ,a.money_settle_date
           ,a.holding_settle_date
           ,a.trade_view_id
           ,a.from_source_no
           ,a.operator_id
           ,a.operator_name
           ,a.login_id
           ,a.balance_log_date
           ,a.internal_cross
           ,a.party_id
           ,a.counter_party_id
           ,a.price_entrust_limit
           ,a.stock_type
           ,a.success_batch_title
           ,a.settle_status
           ,a.status
           ,a.order_id_from_party2
           ,a.type
           ,a.orig_id
           ,a.buyin_board
           ,a.buyin_direction
           ,a.us_exchange
           ,a.`exchange`
           ,a.source_eng_tab_name
           ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS created_time
           ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss') AS updated_time
           ,a.product_type
           ,coalesce(stock_inf.is_va_etf,0) as is_va_etf
           ,a.ds
    FROM
    (
    	SELECT  id
    	       ,client_id
    	       ,account_owner_id
    	       ,fund_account
    	       ,asset_account_id
    	       ,exchange_type
    	       ,currency
    	       ,from_source_id
    	       ,from_source_type
    	       ,execution_report_id
    	       ,stock_code
    	       ,stock_name
    	       ,stock_id
    	       ,null as product_type
    	       ,price
    	       ,quantity
    	       ,amount
    	       ,entrust_price
    	       ,entrust_quantity
    	       ,order_id_to_party
    	       ,order_id_from_party
    	       ,entrust_side
    	       ,order_status
    	       ,cumulative_quantity
    	       ,transact_time
    	       ,verify_md5
    	       ,flag_bit
    	       ,features
    	       ,create_time AS up_create_time
    	       ,update_time AS up_update_time
    	       ,order_id
    	       ,entrust_id
    	       ,entrust_type
    	       ,money_type
    	       ,leaves_quantity
    	       ,contra_broker
    	       ,account_executive
    	       ,null ae_user_id
    	       ,trade_date
    	       ,trade_match_id_from_party
    	       ,entrust_way
    	       ,trade_platform
    	       ,market
    	       ,exec_id
    	       ,clear_date
    	       ,money_settle_date
    	       ,holding_settle_date
    	       ,trade_view_id
    	       ,from_source_no
    	       ,operator_id
    	       ,operator_name
    	       ,login_id
    	       ,balance_log_date
    	       ,internal_cross
    	       ,party_id
    	       ,counter_party_id
    	       ,price_entrust_limit
    	       ,stock_type
    	       ,success_batch_title
    	       ,settle_status
    	       ,status
    	       ,order_id_from_party2
    	       ,type
    	       ,orig_id
    	       ,buyin_board
    	       ,buyin_direction
    	       ,null us_exchange
    	       ,null `exchange`
    	       ,source_eng_tab_name
    	       ,ds
    	FROM {dwd}.{dwd_sas_trd_all_security_success_entrust_di}
    	WHERE ds >= '{last_trade_date}'
    	AND ds <= '{last_date}'
    	AND type <> 2 -- 交易单类型：0-正常，1-新单，2-对冲单,3-前台补单
    	AND status <> -99   -- 状态-0:未设置,1:正常成交 2：成交取消,3：成交后修正,4：成交已转出,5：成交已转入,6：成交后内部取消,7:成交已被纠正，-99：删除
    	UNION ALL
    	SELECT  id
    	       ,client_id
    	       ,account_owner_id
    	       ,fund_account
    	       ,asset_account_id
    	       ,'P' exchange_type
    	       ,currency
    	       ,from_source_id
    	       ,from_source_type
    	       ,execution_report_id
    	       ,stock_code
    	       ,stock_name
    	       ,stock_id
    	       ,product_type
    	       ,price
    	       ,quantity
    	       ,amount
    	       ,entrust_price
    	       ,entrust_quantity
    	       ,order_id_to_party
    	       ,order_id_from_party
    	       ,entrust_side
    	       ,order_status
    	       ,cumulative_quantity
    	       ,transact_time
    	       ,verify_md5
    	       ,flag_bit
    	       ,features
    	       ,create_time AS up_create_time
    	       ,update_time AS up_update_time
    	       ,order_id
    	       ,entrust_id
    	       ,NULL entrust_type
    	       ,money_type
    	       ,leaves_quantity
    	       ,NULL contra_broker
    	       ,account_executive
    	       ,ae_user_id
    	       ,trade_date
    	       ,NULL trade_match_id_from_party
    	       ,entrust_way
    	       ,trade_platform
    	       ,2 market
    	       ,NULL exec_id
    	       ,clear_date
    	       ,money_settle_date
    	       ,holding_settle_date
    	       ,trade_view_id
    	       ,from_source_no
    	       ,operator_id
    	       ,operator_name
    	       ,login_id
    	       ,balance_log_date
    	       ,NULL internal_cross
    	       ,NULL party_id
    	       ,NULL counter_party_id
    	       ,NULL price_entrust_limit
    	       ,stock_type
    	       ,success_batch_title
    	       ,NULL settle_status
    	       ,status
    	       ,null        AS order_id_from_party2
    	       ,null        AS type
    	       ,null        AS orig_id
    	       ,NULL buyin_board
    	       ,NULL buyin_direction
    	       ,us_exchange
    	       ,`exchange`
    	       ,source_eng_tab_name
    	       ,ds
    	FROM {dwd}.{dwd_sas_trd_us_security_success_entrust_di}
    	WHERE ds >= '{last_trade_date}'
    	AND ds <= '{last_date}'
    	AND status <> -99
    ) a
    LEFT JOIN {dws}.{dws_sas_pty_user_info_df} b
    ON a.client_id = b.client_id
    LEFT JOIN
    (
        SELECT distinct ds,stock_code,is_va_etf 
        from {dim}.{dim_sa_pub_stock_basic_inf_df} 
        WHERE ds >= '{last_trade_date}' AND ds <= '{last_date}'
        and is_va_etf=1
    ) stock_inf
    on a.ds=stock_inf.ds and a.stock_code=stock_inf.stock_code
    """
####==========================================================================Code======================================================================================================####
    # 插入主表
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(insert_sql)

if __name__ == '__main__':
    main()
