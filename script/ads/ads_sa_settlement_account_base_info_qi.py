#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_settlement_account_base_info_qi.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : sahm结单季结单客户信息表
# Parameter Description :
# Execution Frequency   ：
# Author                : @Phil
# Create Date           : 2023-02-22
# Data Source           : dws_sas_pty_account_base_info_di,dws_sas_pty_user_info_df,ads_sa_statement_client_cashmovement_qi,ads_sa_statement_client_stockmovement_qi,ads_sa_settlement_trade_all_qi,ads_sa_settlement_account_property_finance_qi,ads_sa_settlement_stock_holding_qi,dim_sa_pub_trade_date_df
# Log                   :
# 1.20241121 合规性要求改造@byron
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    spark = SparkSession.builder.appName("ads_sa_settlement_account_base_info_qi").enableHiveSupport().getOrCreate()

    # User-defined  variable
    target_table = "ads_sa_settlement_account_base_info_qi"
    last_date = str(sys.argv[1])
    quarter_choose = str(sys.argv[2]) if len(sys.argv) > 2  else ''
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dwd = 'sahm_dwd'
    dim = 'sahm_dim'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    ads_sa_statement_client_cashmovement_qi = 'ads_sa_statement_client_cashmovement_qi'
    ads_sa_statement_client_stockmovement_qi = 'ads_sa_statement_client_stockmovement_qi'
    ads_sa_settlement_trade_all_qi = 'ads_sa_settlement_trade_all_qi'
    ads_sa_settlement_account_property_finance_qi = 'ads_sa_settlement_account_property_finance_qi'
    ads_sa_settlement_stock_holding_qi = 'ads_sa_settlement_stock_holding_qi'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'

    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'

    dwd_sas_acc_asset_account_df = 'dwd_sas_acc_asset_account_df'

    dwd_sas_pty_customer_identity_info_df = 'dwd_sas_pty_customer_identity_info_df'
    if quarter_choose == "cur":
        print("执行当前季度结单跑数")
        last_mon_date = spark.sql(f"select last_day(add_months(trunc('{last_date}','QUARTER'),2))  as last_mon_date  ").collect()[
            0].last_mon_date
        # 当前季度最近一个营业日
        last_end_date = last_date
    else:
        last_mon_date = spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1)  as last_mon_date  ").collect()[
            0].last_mon_date
        # 季度最后一个营业日
        last_end_date = spark.sql(
            f"SELECT max(trade_date)  as last_end_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
            0].last_end_date
    last_balance_date = spark.sql(
        f"SELECT max(trade_date)  as last_balance_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
        0].last_balance_date
    # us_rate = spark.sql(
    #     f"select rate from {dim}.{dim_sa_pub_settle_exchange_rate_df} where balance_log_date <= '{last_end_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[
    #     0].rate
    # # print(us_rate)
    # # 1 HKD = 4.56 MYR
    # hk_rate = spark.sql(
    #     f"select rate from {dim}.{dim_sa_pub_settle_exchange_rate_df} where balance_log_date <= '{last_end_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[
    #     0].rate
    author = 'system'

    extract_sql = f''' 
    INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
    SELECT  '{last_mon_date}'                                                  AS init_date
           ,'{last_balance_date}'                                              AS statement_date  
           ,0                                                                  AS capital_account   -- 季结单用户粒度发送
           ,user_info.member_id                                                AS member_id
           ,account_base.account_owner_id                                      AS client_id
           ,3                                                                  AS statement_type
           ,user_info.hs_no                                                    AS hs_no
           ,account_base.chinese_name                                          AS account_name
           ,account_base.english_name                                          AS account_name_en
           ,nvl(default.sahm_decrypt_platform(user_info.communication_address),'')       AS account_address
           ,nvl(account_base.money_account_category,0)                         AS account_type --客户类别
           ,nvl(account_base.org_flag,0)                                       AS member_type --账户类别 
           ,nvl(account_base.priority_level,0)                                 AS main_flag
           ,nvl(user_info.adviser_account,'')  --aecode                        AS ae_code
           ,nvl(user_info.adviser_name,'') --aename                            AS ae_name
           ,if(cashmovement.account_owner_id is not null or stockmovement.account_owner_id is not null or settlement_trade.account_owner_id is not null or property_finance.client_id is not null or stock_holding.client_id is not null,1,0)                               AS statement_send
           ,'{author}'
           ,'{author}'
           ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')
           ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')
           ,0                                                                   AS funds_account    -- 季结单用户粒度发送
           ,default.sahm_decrypt_platform(cid.id_no)                    as id_no
           ,default.sahm_decrypt_platform(user_info.mobile)             as tel_no
           ,asset.exchange_inverstor_id                                 AS invest_id
           ,asset.exchange_security_account                             AS csd_account_number
           ,case account_base.owner_status
                when 1 then 'active'
                when 2 then 'suspend'
                when 3 then 'lost'
                when 4 then 'cancel'
                when 5 then 'dormant'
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
           
           ,COALESCE(stock_holding.sa_total_mv,0)                       AS sa_total_mv
           ,COALESCE(stock_holding.us_total_mv,0)                       AS us_total_mv
           ,COALESCE(stock_holding.fd_total_mv,0)                       AS fd_total_mv
           ,COALESCE(stock_holding.total_mv,0)                          AS total_mv
           ,COALESCE(stock_holding.total_mrmv,0)                        AS total_mrmv
           ,'{last_mon_date}'                                           AS ds
    FROM
    (
        SELECT  
                account_owner_id
               ,max(client_id) client_id
               ,max(chinese_name) chinese_name
               ,max(english_name) english_name
               ,0 org_flag
               ,0 money_account_category
               ,0 priority_level
               ,max(owner_status) as owner_status
        FROM {dws}.{dws_sas_pty_account_base_info_di}
        WHERE ds = '{last_end_date}' group by account_owner_id
    ) account_base
    LEFT JOIN {dws}.{dws_sas_pty_user_info_df} user_info
    ON account_base.account_owner_id = user_info.bss_id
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
            account_owner_id
            ,array_join(collect_set( concat(cast(fund_account as string),':',cast(exchange_security_account as string)) ),',') as exchange_security_account
            ,max(exchange_inverstor_id)     as exchange_inverstor_id
        FROM {dwd}.{dwd_sas_acc_asset_account_df}
        group by account_owner_id
    ) asset
    on account_base.account_owner_id = asset.account_owner_id
    LEFT JOIN
    (
        SELECT  account_owner_id
        FROM {ads}.{ads_sa_statement_client_cashmovement_qi}
        WHERE ds = '{last_mon_date}'
        AND settlement_type = 3
        GROUP BY  account_owner_id
    ) cashmovement --该用户是否有资金变动
    ON account_base.account_owner_id = cashmovement.account_owner_id
    LEFT JOIN
    (
        SELECT  account_owner_id
        FROM {ads}.{ads_sa_statement_client_stockmovement_qi}
        WHERE ds = '{last_mon_date}'
        AND settlement_type = 3
        GROUP BY  account_owner_id
    ) stockmovement  --该用户是否有证券变动
    ON account_base.account_owner_id = stockmovement.account_owner_id
    LEFT JOIN
    (
        SELECT  account_owner_id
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
                
        FROM {ads}.{ads_sa_settlement_trade_all_qi}
        WHERE ds = '{last_mon_date}'
        AND statement_type = 3
        GROUP BY  account_owner_id 
    ) settlement_trade  --该用户是否有交易
    ON account_base.account_owner_id = settlement_trade.account_owner_id
    LEFT JOIN
    (
        SELECT  client_id
        FROM {ads}.{ads_sa_settlement_account_property_finance_qi}
        WHERE ds = '{last_mon_date}'
        AND (net_equity <> 0 or settled_balance <> 0 or unsettled_balance <> 0 or total_investment_percent <> 0)
        group by client_id
    ) property_finance   --该用户是否有资产
    ON property_finance.client_id = account_base.account_owner_id
     LEFT JOIN
    (
        SELECT  client_id
                ,sum(case when exchange_type='SA'   then market_value end)      as sa_total_mv          -- 沙股总市值
                ,sum(case when exchange_type='P'    then market_value end)      as us_total_mv          -- 美股总市值
                ,sum(case when exchange_type='fund' then market_value end)      as fd_total_mv          -- 基金股总市值
                ,SUM(summary_market_value_local)                                as total_mv             -- 总市值
                ,sum(case when exchange_type='SA'   then marginable_value end)  as sa_total_mrmv        -- 沙股可抵压总市值
                ,sum(case when exchange_type='P'    then marginable_value end)  as us_total_mrmv        -- 美股可抵压总市值
                ,SUM(summary_margin_value_local)                                as total_mrmv           -- 可抵压总市值
        FROM 
        (
            SELECT
                t.client_id
                ,t.capital_account
                ,case when t.item_type=3 then 'fund' else t.exchange_type end   as exchange_type
                ,sum(case when t.item_type<>3 then t.market_value
                       else nvl(market_value* IF(t.money_type='SAR',1,change_rate.rate),0) end
                 )                                                       as market_value -- 当前实际只有基金才可能会多币种，沙股和美股单一币种
                ,sum(case when item_type<>3 then marginable_value
                       else nvl(marginable_value * IF(t.money_type='SAR',1,change_rate.rate),0) end 
                )                                                       as marginable_value
                ,MAX(summary_market_value_local)                            as summary_market_value_local
                ,MAX(summary_margin_value_local)                            as summary_margin_value_local
            FROM {ads}.{ads_sa_settlement_stock_holding_qi} t
            left join
            (
                SELECT  origin_currency
                        ,rate
                from
                (
                SELECT  origin_currency
                        ,rate
                        ,row_number() over(partition by origin_currency order by balance_log_date desc) as rn
                FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
                WHERE balance_log_date <= '{last_end_date}'
                AND exchange_rate_type = 2
                AND dest_money_type = 32
                AND calculate_method = 0
                ) t 
                where  t.rn=1
            ) change_rate on t.money_type = change_rate.origin_currency
            WHERE t.ds = '{last_mon_date}'
            AND t.current_share <> 0 
            GROUP BY t.client_id,t.capital_account,case when t.item_type=3 then 'fund' else t.exchange_type end
        ) t
        group by client_id
    ) stock_holding  --该用户是否有持仓
    ON stock_holding.client_id = account_base.account_owner_id
    '''

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(extract_sql)


main()
