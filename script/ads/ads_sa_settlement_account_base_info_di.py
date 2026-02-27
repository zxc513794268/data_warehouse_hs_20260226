#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_settlement_account_base_info_di.py
# Program Version       : V3.00
# Function Description  : ads层开发脚本
# Business Description  : 统一结单客户信息表
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : @Phil
# Create Date           : 2023-02-22
# Data Source           : dws_sas_pty_account_base_info_di,ads_sa_settlement_trade_all_di,dws_sas_pty_user_info_df,dim_sa_pub_trade_date_df
# Log                   :
# 1.20240831 新增OWS基金类型数据@byron
# 2.20241120 合规性要求改造@byron
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


#
def main():
    ####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_settlement_account_base_info_di").enableHiveSupport().getOrCreate()

    ####====================================================================== Parameter ===================================================================================================####

    # User-defined  variable
    target_table = "ads_sa_settlement_account_base_info_di"
    start_date = str(sys.argv[1])
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dwd = 'sahm_dwd'
    dim = 'sahm_dim'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    ads_sa_settlement_trade_all_di = 'ads_sa_settlement_trade_all_di'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    # 新增ows基金
    dwd_sas_trd_statement_base_info_di = 'dwd_sas_trd_statement_base_info_di'
    # 合规性要求改造
    dwd_sas_acc_asset_account_df = 'dwd_sas_acc_asset_account_df'

    dwd_sas_pty_customer_identity_info_df = 'dwd_sas_pty_customer_identity_info_df'
    author = 'system'
    #获取沙股上一个交易日日期
    last_trade_date_rdd =spark.sql(f"""
        select max(trade_date) as last_trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{start_date}'
        and sa_trade_status <> '0'
        """).select("last_trade_date").rdd
    if not last_trade_date_rdd.isEmpty():
        last_trade_date = last_trade_date_rdd.max()[0]
    else:
        last_trade_date = start_date
    for last_date in (start_date,last_trade_date):
        extract_sql = f'''
        INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
        SELECT  '{last_date}' AS init_date
               ,'{last_date}' AS statement_date
               ,account_base.fund_account
               ,user_info.member_id
               ,account_base.client_id
               ,1
               ,user_info.hs_no
               ,account_base.chinese_name
               ,account_base.english_name
               ,nvl(default.sahm_decrypt_platform(user_info.communication_address),'') as account_address
               ,nvl(account_base.money_account_category,0)              as account_type --账户类别
               ,nvl(account_base.org_flag,0)                            as member_type  --客户类别
               ,nvl(account_base.priority_level,0)                      as main_flag
               ,nvl(user_info.adviser_account,'')                       as ae_code      --aecode
               ,nvl(user_info.adviser_name,'')                          as ae_name      --aename
               ,if(settlement_trade.fund_account is not null,1,0)       as statement_send
               ,'{author}'                                              as created_by
               ,'{author}'                                              as updated_by
               ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')   as created_time
               ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')   as updated_time
               ,funds_info.funds_account                                as funds_account    -- 基金账号
               ,default.sahm_decrypt_platform(cid.id_no)                as id_no
               ,default.sahm_decrypt_platform(user_info.mobile)         as tel_no
               ,asset.exchange_inverstor_id                             AS invest_id
               ,asset.exchange_security_account                         AS csd_account_number
               ,case account_base.money_account_status
                    when 1 then 'active'
                    when 2 then 'suspend'
                    when 3 then 'lost'
                    when 4 then 'cancel'
                    when 5 then 'dormant'
                    when 6 then 'transfering_in'
                    when 7 then 'transfering_out'
                    when 8 then 'transfer_finish'
                    when 9 then 'transfer_down_finish'
                    else '' end                                             AS account_status
               ,COALESCE(settlement_trade.trade_sa_total_buy_amount,0)      AS trade_sa_total_buy_amount
               ,COALESCE(settlement_trade.trade_sa_total_buy_fee,0)         AS trade_sa_total_buy_fee
               ,COALESCE(settlement_trade.trade_sa_total_buy_net_amount,0)  AS trade_sa_total_buy_net_amount
               ,COALESCE(settlement_trade.trade_sa_total_sell_amount,0)     AS trade_sa_total_sell_amount
               ,COALESCE(settlement_trade.trade_sa_total_sell_fee,0)        AS trade_sa_total_sell_fee
               ,COALESCE(settlement_trade.trade_sa_total_sell_net_amount,0) AS trade_sa_total_sell_net_amount
               ,COALESCE(settlement_trade.trade_sa_total_fee,0)             AS trade_sa_total_fee
               ,COALESCE(settlement_trade.trade_sa_total_amount_change,0)   AS trade_sa_total_amount_change
               
               ,COALESCE(settlement_trade.trade_us_total_buy_amount,0)      AS trade_us_total_buy_amount
               ,COALESCE(settlement_trade.trade_us_total_buy_fee,0)         AS trade_us_total_buy_fee
               ,COALESCE(settlement_trade.trade_us_total_buy_net_amount,0)  AS trade_us_total_buy_net_amount
               ,COALESCE(settlement_trade.trade_us_total_sell_amount,0)     AS trade_us_total_sell_amount
               ,COALESCE(settlement_trade.trade_us_total_sell_fee,0)        AS trade_us_total_sell_fee
               ,COALESCE(settlement_trade.trade_us_total_sell_net_amount,0) AS trade_us_total_sell_net_amount
               ,COALESCE(settlement_trade.trade_us_total_fee,0)             AS trade_us_total_fee
               ,COALESCE(settlement_trade.trade_us_total_amount_change,0)   AS trade_us_total_amount_change
               
               ,COALESCE(settlement_trade.trade_fd_total_buy_amount,0)      AS trade_fd_total_buy_amount
               ,COALESCE(settlement_trade.trade_fd_total_buy_fee,0)         AS trade_fd_total_buy_fee
               ,COALESCE(settlement_trade.trade_fd_total_buy_net_amount,0)  AS trade_fd_total_buy_net_amount
               ,COALESCE(settlement_trade.trade_fd_total_sell_amount,0)     AS trade_fd_total_sell_amount
               ,COALESCE(settlement_trade.trade_fd_total_sell_fee,0)        AS trade_fd_total_sell_fee
               ,COALESCE(settlement_trade.trade_fd_total_sell_net_amount,0) AS trade_fd_total_sell_net_amount
               ,COALESCE(settlement_trade.trade_fd_total_fee,0)             AS trade_fd_total_fee
               ,COALESCE(settlement_trade.trade_fd_total_amount_change,0)   AS trade_fd_total_amount_change

               ,COALESCE(settlement_trade.total_transaction_amount,0)       AS total_transaction_amount
               ,COALESCE(settlement_trade.total_fee,0)                      AS total_fee
               ,COALESCE(settlement_trade.total_amount_change,0)            AS total_amount_change
               
               ,COALESCE(settlement_trade.settled_sa_buy_amount,0)          AS settled_sa_buy_amount
               ,COALESCE(settlement_trade.settled_sa_sell_amount,0)         AS settled_sa_sell_amount
               ,COALESCE(settlement_trade.settled_sa_total_amount,0)        AS settled_sa_total_amount
               ,COALESCE(settlement_trade.settled_us_buy_amount,0)          AS settled_us_buy_amount
               ,COALESCE(settlement_trade.settled_us_sell_amount,0)         AS settled_us_sell_amount
               ,COALESCE(settlement_trade.settled_us_total_amount,0)        AS settled_us_total_amount
               ,COALESCE(settlement_trade.settled_fd_buy_amount,0)          AS settled_fd_buy_amount
               ,COALESCE(settlement_trade.settled_fd_sell_amount,0)         AS settled_fd_sell_amount
               ,COALESCE(settlement_trade.settled_fd_total_amount,0)        AS settled_fd_total_amount
               ,COALESCE(settlement_trade.settled_trades_equ,0)             AS settled_trades_equ
               
               ,COALESCE(settlement_trade.unsettled_sa_buy_amount,0)        AS unsettled_sa_buy_amount
               ,COALESCE(settlement_trade.unsettled_sa_sell_amount,0)       AS unsettled_sa_sell_amount
               ,COALESCE(settlement_trade.unsettled_sa_total_amount,0)      AS unsettled_sa_total_amount
               ,COALESCE(settlement_trade.unsettled_us_buy_amount,0)        AS unsettled_us_buy_amount
               ,COALESCE(settlement_trade.unsettled_us_sell_amount,0)       AS unsettled_us_sell_amount
               ,COALESCE(settlement_trade.unsettled_us_total_amount,0)      AS unsettled_us_total_amount
               ,COALESCE(settlement_trade.unsettled_fd_buy_amount,0)        AS unsettled_fd_buy_amount
               ,COALESCE(settlement_trade.unsettled_fd_sell_amount,0)       AS unsettled_fd_sell_amount
               ,COALESCE(settlement_trade.unsettled_fd_total_amount,0)      AS unsettled_fd_total_amount
               ,COALESCE(settlement_trade.unsettled_trades_equ,0)           AS unsettled_trades_equ
               ,'{last_date}' ds
        FROM
        (
            SELECT  fund_account
                   ,client_id
                   ,account_owner_id
                   ,chinese_name
                   ,english_name
                   ,org_flag
                   ,money_account_category
                   ,priority_level
                   ,money_account_status
            FROM {dws}.{dws_sas_pty_account_base_info_di}
            WHERE ds = '{last_date}'
        ) account_base
        LEFT JOIN {dws}.{dws_sas_pty_user_info_df} user_info
        ON account_base.client_id = user_info.client_id
        LEFT JOIN 
        (
            SELECT member_id
                , max(id_no) as id_no
            FROM {dwd}.{dwd_sas_pty_customer_identity_info_df}
            group by member_id
        ) cid
        on user_info.member_id=cid.member_id
        LEFT JOIN 
        (
            SELECT
                fund_account
                ,max(exchange_security_account) as exchange_security_account
                ,max(exchange_inverstor_id)     as exchange_inverstor_id
            FROM {dwd}.{dwd_sas_acc_asset_account_df}
            group by fund_account
        ) asset
        on account_base.fund_account = asset.fund_account
        LEFT JOIN
        (  -- 资金号当日是否有交易/结算/待结算
            SELECT  
                fund_account
                -- 交易摘要-沙股
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'SA' and entrust_bs in (1,3) then balance end)                        AS trade_sa_total_buy_amount 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'SA' and entrust_bs in (1,3) then abs(balance-settle_balance) end)    AS trade_sa_total_buy_fee 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'SA' and entrust_bs in (1,3) then settle_balance end)                 AS trade_sa_total_buy_net_amount 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'SA' and entrust_bs in (2,4) then balance end)                        AS trade_sa_total_sell_amount 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'SA' and entrust_bs in (2,4) then abs(balance-settle_balance) end)    AS trade_sa_total_sell_fee 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'SA' and entrust_bs in (2,4) then settle_balance end)                 AS trade_sa_total_sell_net_amount 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'SA' then abs(balance-settle_balance) end)                            AS trade_sa_total_fee 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'SA' then IF(entrust_bs in (2,4),settle_balance,-settle_balance) end) AS trade_sa_total_amount_change
                -- 交易摘要-美股
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'P' and entrust_bs in (1,3) then balance end)                        AS trade_us_total_buy_amount 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'P' and entrust_bs in (1,3) then abs(balance-settle_balance) end)    AS trade_us_total_buy_fee 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'P' and entrust_bs in (1,3) then settle_balance end)                 AS trade_us_total_buy_net_amount 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'P' and entrust_bs in (2,4) then balance end)                        AS trade_us_total_sell_amount 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'P' and entrust_bs in (2,4) then abs(balance-settle_balance) end)    AS trade_us_total_sell_fee 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'P' and entrust_bs in (2,4) then settle_balance end)                 AS trade_us_total_sell_net_amount 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'P' then abs(balance-settle_balance) end)                            AS trade_us_total_fee 
                ,sum(case when item_type=1 and data_type=1 and exchange_type= 'P' then IF(entrust_bs in (2,4),settle_balance,-settle_balance) end) AS trade_us_total_amount_change
                -- 交易摘要-ows基金
                ,sum(case when item_type=3 and data_type=1 and entrust_bs in (1,3) then balance*exchange_rate end)                                 AS trade_fd_total_buy_amount 
                ,sum(case when item_type=3 and data_type=1 and entrust_bs in (1,3) then abs(balance-settle_balance)*exchange_rate end)             AS trade_fd_total_buy_fee 
                ,sum(case when item_type=3 and data_type=1 and entrust_bs in (1,3) then sar_balance end)                                           AS trade_fd_total_buy_net_amount 
                ,sum(case when item_type=3 and data_type=1 and entrust_bs in (2,4) then balance*exchange_rate end)                                 AS trade_fd_total_sell_amount 
                ,sum(case when item_type=3 and data_type=1 and entrust_bs in (2,4) then abs(balance-settle_balance)*exchange_rate end)             AS trade_fd_total_sell_fee 
                ,sum(case when item_type=3 and data_type=1 and entrust_bs in (2,4) then sar_balance end)                                           AS trade_fd_total_sell_net_amount 
                ,sum(case when item_type=3 and data_type=1 then abs(balance-settle_balance)*exchange_rate end)                                     AS trade_fd_total_fee 
                ,sum(case when item_type=3 and data_type=1 then IF(entrust_bs in (2,4),sar_balance,-sar_balance) end)                              AS trade_fd_total_amount_change
                -- 交易摘要-汇总
                ,sum(case when data_type=1 then balance*exchange_rate end)                                                                          AS total_transaction_amount
                ,sum(case when data_type=1 then abs(balance-settle_balance)*exchange_rate end )                                                     AS total_fee
                ,sum(case when data_type=1 then IF(entrust_bs in (2,4),sar_balance,-sar_balance ) end)                                              AS total_amount_change
                -- 结算-沙股
                ,sum(case when item_type=1 and data_type=2 and exchange_type= 'SA' and entrust_bs in (1,3) then settle_balance end)                     AS settled_sa_buy_amount
                ,sum(case when item_type=1 and data_type=2 and exchange_type= 'SA' and entrust_bs in (2,4) then settle_balance end)                     AS settled_sa_sell_amount
                ,sum(case when item_type=1 and data_type=2 and exchange_type= 'SA' then IF(entrust_bs in (2,4) ,settle_balance,-settle_balance) end)    AS settled_sa_total_amount
                -- 结算-美股
                ,sum(case when item_type=1 and data_type=2 and exchange_type= 'P' and entrust_bs in (1,3) then settle_balance end)                      AS settled_us_buy_amount
                ,sum(case when item_type=1 and data_type=2 and exchange_type= 'P' and entrust_bs in (2,4) then settle_balance end)                      AS settled_us_sell_amount
                ,sum(case when item_type=1 and data_type=2 and exchange_type= 'P' then IF(entrust_bs in (2,4) ,settle_balance,-settle_balance) end)     AS settled_us_total_amount
                -- 结算-ows基金
                ,sum(case when item_type=3 and data_type=2 and entrust_bs in (1,3) then sar_balance end)                                                AS settled_fd_buy_amount
                ,sum(case when item_type=3 and data_type=2 and entrust_bs in (2,4) then sar_balance end)                                                AS settled_fd_sell_amount
                ,sum(case when item_type=3 and data_type=2 then IF(entrust_bs in (2,4) ,sar_balance,-sar_balance) end)                                  AS settled_fd_total_amount
                ,sum(case when  data_type=2   then IF(entrust_bs in (2,4) ,sar_balance,-sar_balance) end)                                               AS settled_trades_equ
                -- 待结算-沙股
                ,sum(case when item_type=1 and data_type=3 and exchange_type= 'SA' and entrust_bs in (1,3) then settle_balance end)                     AS unsettled_sa_buy_amount
                ,sum(case when item_type=1 and data_type=3 and exchange_type= 'SA' and entrust_bs in (2,4) then settle_balance end)                     AS unsettled_sa_sell_amount
                ,sum(case when item_type=1 and data_type=3 and exchange_type= 'SA' then IF(entrust_bs in (2,4) ,settle_balance,-settle_balance) end)    AS unsettled_sa_total_amount
                -- 待结算-美股
                ,sum(case when item_type=1 and data_type=3 and exchange_type= 'P' and entrust_bs in (1,3) then settle_balance end)                      AS unsettled_us_buy_amount
                ,sum(case when item_type=1 and data_type=3 and exchange_type= 'P' and entrust_bs in (2,4) then settle_balance end)                      AS unsettled_us_sell_amount
                ,sum(case when item_type=1 and data_type=3 and exchange_type= 'P' then IF(entrust_bs in (2,4) ,settle_balance,-settle_balance) end)     AS unsettled_us_total_amount
                -- 待结算-ows基金
                ,sum(case when item_type=3 and data_type=3 and entrust_bs in (1,3) then sar_balance end)                                                AS unsettled_fd_buy_amount
                ,sum(case when item_type=3 and data_type=3 and entrust_bs in (2,4) then sar_balance end)                                                AS unsettled_fd_sell_amount
                ,sum(case when item_type=3 and data_type=3 then IF(entrust_bs in (2,4) ,sar_balance,-sar_balance) end)                                  AS unsettled_fd_total_amount
                ,sum(case when data_type=3 then IF(entrust_bs in (2,4) ,sar_balance,-sar_balance) end)                                                  AS unsettled_trades_equ
                
            FROM {ads}.{ads_sa_settlement_trade_all_di}
            WHERE ds = '{last_date}'
            AND statement_type = 1
            GROUP BY  fund_account
        ) settlement_trade
        ON account_base.fund_account = settlement_trade.fund_account
        LEFT JOIN
        (
            SELECT
                 base_money_account_id  as fund_account
                 ,max(funds_account)    as funds_account
            FROM {dwd}.{dwd_sas_trd_statement_base_info_di}
            WHERE ds='{start_date}'
            and date_type=1
            and status=1
            group by base_money_account_id
        ) funds_info
        on account_base.fund_account = funds_info.fund_account
     '''
####=========================================================================Code======================================================================================================####

        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        spark.sql(extract_sql)
    print("沙股成交矫正跑数日期为："+start_date+"&"+last_trade_date)

main()
