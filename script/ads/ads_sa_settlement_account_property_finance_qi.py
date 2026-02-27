#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_settlement_account_property_finance_qi.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 统一结单客户财务资产表
# Parameter Description :
# Execution Frequency   ：QUARTER
# Author                : @Phil
# Create Date           : 2023-02-22
# Data Source           : dws_sas_pty_account_base_info_di,dws_mas_pty_user_info_df,dws_mas_ast_client_stock_inf_di,dim_ma_pub_settle_exchange_rate_df,dws_mas_ast_client_fund_inf_di,ads_ma_settlement_trade_all_di,ads_ma_settlement_stock_holding_mi,dwd_sas_pty_account_owner_di,dim_sa_pub_trade_date_df
# Log                   :
# 2024-03-17: 1.从用户ID粒度改为资金粒度(持仓摘要mrmv总和&交易模块汇总还是用户粒度) 2.margin状态更新由(2,3,4,6)改为(2,3,4)
# 2024-09-02: 新增OWS基金@byron
# 2024-11-21：合规性要求改造@byron
# 2025-01-05: margin_status取值判断改为根据dws_sas_ast_client_fund_inf_di.money_account_category判断
#**************************************************************************************************

from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime

def main():

    spark = SparkSession.builder.appName("ads_sa_settlement_account_property_finance_qi").enableHiveSupport().getOrCreate()


    # User-defined  variable
    target_table = "ads_sa_settlement_account_property_finance_qi"
    last_date = str(sys.argv[1])
    quarter_choose = str(sys.argv[2]) if len(sys.argv) > 2  else ''
    dws='sahm_dws'
    ads='sahm_ads'
    dim='sahm_dim'
    dwd='sahm_dwd'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    # dws_sas_ast_client_stock_inf_di = 'dws_sas_ast_client_stock_inf_di'
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    dws_sas_ast_client_fund_inf_di = 'dws_sas_ast_client_fund_inf_di'
    ads_sa_settlement_trade_all_qi = 'ads_sa_settlement_trade_all_qi'
    ads_sa_settlement_stock_holding_qi = 'ads_sa_settlement_stock_holding_qi'
    ads_sa_statement_client_cashmovement_qi = 'ads_sa_statement_client_cashmovement_qi'
    # dwd_sas_pty_account_owner_di = 'dwd_sas_pty_account_owner_di'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'

    # last_mon_date-季结单所在季度最后一天,last_end_date-跑结单取数最后一个日期,last_summary_date-本次季节单上一份季度结单数据日期
    if quarter_choose == "cur":
        print("执行当前季度结单跑数")
        last_mon_date = spark.sql(f"select last_day(add_months(trunc('{last_date}','QUARTER'),2))  as last_mon_date  ").collect()[
            0].last_mon_date
        # 当前季度最近一个营业日
        last_end_date = last_date
        last_summary_date=spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1)  as last_summary_date  ").collect()[
            0].last_summary_date
    else:
        print("执行上一个季度结单跑数")
        last_mon_date = spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1)  as last_mon_date  ").collect()[
            0].last_mon_date
        # 季度最后一个营业日
        last_end_date = spark.sql(
            f"SELECT max(trade_date)  as last_end_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
            0].last_end_date
        last_summary_date=spark.sql(f"select last_day(add_months(trunc('{last_date}','QUARTER'),-2))  as last_summary_date  ").collect()[
            0].last_summary_date
    # last_balance_date-季结单最后一个营业日期
    last_balance_date = spark.sql(
        f"SELECT max(trade_date)  as last_balance_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
        0].last_balance_date
    # 跑结单季度的上一季度最后一个日期
    last_2_mon_date = spark.sql(f"select last_day(add_months('{last_end_date}',-3))  as last_2_mon_date  ").collect()[
            0].last_2_mon_date
    last_2_end_date = spark.sql(
        f"SELECT max(trade_date)  as last_end_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_2_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
        0].last_end_date
    us_rate = spark.sql(f"select rate from {dim}.{dim_sa_pub_settle_exchange_rate_df} where balance_log_date <= '{last_end_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate
    # 1 HKD = 4.56 MYR
    hk_rate = spark.sql(f"select rate from {dim}.{dim_sa_pub_settle_exchange_rate_df} where balance_log_date <= '{last_end_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate

    author = 'system'
    all_date_map =  {'last_mon_date': f'{last_mon_date}'
    ,'last_end_date': f'{last_end_date}'
    ,'last_summary_date': f'{last_summary_date}'
    ,'last_balance_date': f'{last_balance_date}'
    ,'last_2_mon_date': f'{last_2_mon_date}'
    ,'last_2_end_date': f'{last_2_end_date}'
    ,'us_rate': f'{us_rate}'
    ,'hk_rate': f'{hk_rate}'

    }

    print("【季度结单任务特殊日期】"+str(all_date_map))
    exchange_rate_sql = f"""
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
    """
    last2_exchange_rate_sql = f"""
    SELECT  origin_currency
            ,rate
    from
    (
        SELECT  origin_currency
                ,rate
                ,row_number() over(partition by origin_currency order by balance_log_date desc) as rn
        FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
        WHERE balance_log_date <= '{last_2_end_date}'
        AND exchange_rate_type = 2
        AND dest_money_type = 32
        AND calculate_method = 0
    ) t 
    where  t.rn=1
    """
    extract_sql = f''' 
    INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
    SELECT  '{last_mon_date}'                                                                                           AS init_date
           ,'{last_balance_date}'                                                                                       AS statement_date
           ,a.fund_account                                                                                              AS capital_account
           ,a.member_id                                                                                                 AS member_id
           ,3                                                                                                           AS statement_type
           ,a.account_owner_id                                                                                          AS client_id
           ,a.settled_balance                                                                                           AS settled_balance                  -- 资金号已交收金额,SAR
           ,a.unsettled_balance                                                                                         AS unsettled_balance                -- 资金号未交收金额,SAR
           ,a.credit_limit                                                                                              AS credit_limit                     -- 资金号信用限额,USD
           ,a.credit_limit_local                                                                                        AS credit_limit_local               -- 资金号信用限额,SAR
           ,a.financing_type                                                                                            AS financing_type                   -- 资金号融资类型
           ,a.maturity_date                                                                                             AS maturity_date                    -- 资金号限额到期日
           ,0                                                                                                           AS hk_investment                    -- 资金号港股持仓市值,SAR
           ,a.local_investment                                                                                          AS local_investment                 -- 资金号沙股持仓市值,SAR
           ,a.us_investment                                                                                             AS us_investment                    -- 资金号美股持仓市值,SAR
           ,a.total_investment                                                                                          AS total_investment                 -- 资金号总市值,SAR
           ,a.total_balance                                                                                             AS total_balance                    -- 资金号总资产,SAR
           ,a.marginable_value                                                                                          AS marginable_value                 -- 资金号可抵押市值,SAR
           ,round(a.settled_balance,2)+round(a.unsettled_balance,2)+round(a.total_investment,2)                         AS net_equity                       -- 资金号资产净值,SAR
           ,0 as total_investment_percent           -- 不在维护占比计算
           ,0 AS hk_investment_percent              -- 用户港股持仓占比,不在维护占比计算
           ,0 as local_investment_percent           -- 不在维护占比计算
           ,0 as us_investment_percent              -- 不在维护占比计算
           ,0  AS settled_balance_percent           -- 不在维护占比计算
           ,0  AS hk_settled_balance_percent        -- 用户港股已交收金额占比,不在维护占比计算
           ,0 as us_settled_balance_percent         -- 不在维护占比计算
           ,0 as local_settled_balance_percent      -- 不在维护占比计算
           ,0                                                                                                           AS hk_to_local_rate                 -- 港币兑沙币账面汇率
           ,a.us_to_local_rate                                                                                          AS us_to_local_rate                 -- 美元兑沙币账面汇率
           ,0                                                                                                           AS hk_settled_balance               -- 资金号港币结算金额,HKD
           ,a.us_settled_balance                                                                                        AS us_settled_balance               -- 资金号美元结算金额,USD
           ,a.local_settled_balance                                                                                     AS local_settled_balance            -- 资金号沙币结算金额,USD
           ,a.hk_settled_balance_local                                                                                  AS hk_settled_balance_local         -- 资金号港币结算金额换汇,SAR
           ,a.us_settled_balance_local                                                                                  AS us_settled_balance_local         -- 资金号美元结算金额换汇,SAR
           ,a.margin_call                                                                                               AS margin_call                      -- 资金号追收保证金,SAR
           ,a.trade_settle_local_balance                                                                                AS settled_trades_equ               -- 用户结算交易总金额（本地币种）
           ,a.trade_unsettle_local_balance                                                                              AS unsettled_trades_equ             -- 用户待结算交易总金额（本地币种）
           ,a.total_mrmv                                                                                                AS total_mrmv                       -- 用户'持仓摘要mrmv总和（新元）'
           ,a.cash_balance_person                                                                                       AS settled_balance_person           -- 用户账面结余,SAR(结算金额改为账面结余)
           ,a.hk_cash_balance_person                                                                                    AS hk_settled_balance_person        -- 用户港币结算金额,HKD(结算金额改为账面结余)
           ,a.us_cash_balance_person                                                                                    AS us_settled_balance_person        -- 用户美元结算金额,USD(结算金额改为账面结余)
           ,a.local_cash_balance_person                                                                                 AS local_settled_balance_person     -- 用户沙币结算金额,SAR(结算金额改为账面结余)
           ,a.hk_cash_balance_local_person                                                                              AS hk_settled_balance_local_person  -- 用户港币结算金额换汇,SAR(结算金额改为账面结余)
           ,a.us_cash_balance_local_person                                                                              AS us_settled_balance_local_person  -- 用户美元结算金额换汇,SAR(结算金额改为账面结余)
           ,a.hk_investment_person                                                                                      AS hk_investment_person             -- 用户港股持仓市值,SAR
           ,a.sa_investment_person                                                                                      AS local_investment_person          -- 用户沙股持仓市值,SAR
           ,a.us_investment_person                                                                                      AS us_investment_person             -- 用户美股持仓市值,SAR
           ,a.total_investment_person                                                                                   AS total_investment_person          -- 用户总投资(持仓),SAR
           ,a.total_balance_person                                                                                      AS total_balance_person             -- 用户总资产(结算+投资),SAR
           ,'{author}'                                                                                                  AS created_by                       -- 创建人
           ,'{author}'                                                                                                  AS updated_by                       -- 更新人
           ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')                                                       AS created_time                     -- 创建时间
           ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')                                                       AS updated_time                     -- 更新时间
           ,a.fund_investment                                                                                           AS fund_investment                  -- 资金号基金持仓市值,SAR
           ,0 as fund_investment_percent -- 不在维护
           ,a.fund_investment_person                                                                                    AS fund_investment_person           -- 用户基金持仓市值,SAR
           
           ,COALESCE(last_qut_stock.last_investment_person,0)+COALESCE(last_qut_fund.last_settled_balance_person,0)     AS last_balance_person
           ,COALESCE(last_qut_fund.last_settled_balance_person,0)                                                       AS last_settled_balance_person
           ,COALESCE(last_qut_fund.last_hk_settled_balance_person,0)                                                    AS last_hk_settled_balance_person
           ,COALESCE(last_qut_fund.last_us_settled_balance_person,0)                                                    AS last_us_settled_balance_person
           ,COALESCE(last_qut_fund.last_local_settled_balance_person,0)                                                 AS last_local_settled_balance_person
           ,COALESCE(last_qut_stock.last_investment_person,0)                                                           AS last_investment_person
           ,COALESCE(last_qut_stock.last_hk_investment_person,0)                                                        AS last_hk_investment_person
           ,COALESCE(last_qut_stock.last_local_investment_person,0)                                                     AS last_local_investment_person
           ,COALESCE(last_qut_stock.last_us_investment_person,0)                                                        AS last_us_investment_person
           ,COALESCE(last_qut_stock.last_fund_investment_person,0)                                                      AS last_fund_investment_person
           -- 资金流水汇总值
           ,COALESCE(cmq.cashmovement_total_person,0)                                                                   AS cashmovement_total_person
           ,'{last_mon_date}' ds
       FROM
       (
            SELECT  user_info.member_id
                   ,asset_account.client_id
                   ,asset_account.account_owner_id
                   ,asset_account.fund_account
                   ,nvl(client_fund.account_settled_balance,0)                                                                                                          AS settled_balance              -- 资金号 已交收金额,SAR
                   ,nvl(client_fund.account_unsettled_balance,0)                                                                                                        AS unsettled_balance            -- 资金号 未交收金额,SAR
                   ,nvl(client_stock.account_market_value,0)                                                                                                            AS total_investment             -- 资金号 资金号总市值,SAR
                   ,nvl(client_fund.account_settled_balance,0)+nvl(client_fund.account_unsettled_balance,0)+nvl(client_stock.account_market_value,0)                    AS net_equity                   -- 资金号 资金号资产净值（不含利息）,SAR
                   ,nvl(client_stock.sa_margin_value,0)+nvl(client_stock.us_margin_value,0)                                                                             AS marginable_value             -- 资金号 可抵押市值,SAR
                   ,nvl(client_fund_us.margin_limit,0)                                                                                                                  AS credit_limit                 -- 资金号 信用限额,USD
                   ,coalesce(client_fund_us.margin_limit,client_fund_sa.margin_limit_sa,0)                                                                              AS credit_limit_local           -- 资金号 信用限额,原币种数值
                   ,CASE WHEN client_fund_sa.margin_type = 0 THEN null
                         WHEN client_fund_sa.margin_type = 1 THEN 'Free Margin'
                         WHEN client_fund_sa.margin_type = 2 THEN 'Murabaha Margin'
                         WHEN client_fund_sa.margin_type = 3 THEN 'Free Margin Trading'  ELSE nvl(client_fund_sa.margin_type,'') END                                    AS financing_type               -- 融资类型
                   ,nvl(client_fund_sadate.margin_limit_expiry_date,'')                                                                                                 AS maturity_date                -- 限额到期日
                   ,nvl(client_fund.account_margin_call,0)                                                                                                              AS margin_call                  -- 资金号 追收保证金,SAR
                   ,nvl(client_stock.hk_market_value,0)                                                                                                                 AS hk_investment                -- 资金号 港股持仓市值,SAR
                   ,nvl(client_stock.sa_market_value,0)                                                                                                                 AS local_investment             -- 资金号 沙股持仓市值,SAR
                   ,nvl(client_stock.us_market_value,0)                                                                                                                 AS us_investment                -- 资金号 美股持仓市值,SAR
                   ,nvl(client_stock.fund_market_value,0)                                                                                                               AS fund_investment              -- 资金号 基金持仓市值,SAR
                   ,nvl(client_stock.account_market_value,0)+nvl(client_fund.account_settled_balance,0)                                                                 AS total_balance                -- 资金号 总资产金额
                   ,sum(nvl(client_stock.account_market_value,0)+nvl(client_fund.account_cash_balance,0))  over(partition by asset_account.account_owner_id)            AS total_balance_person         -- 用户 总资产金额(持仓+账面结余)
                   ,sum(nvl(client_fund.account_settled_balance,0)) over(partition by asset_account.account_owner_id)                                                   AS settled_balance_person       -- 用户 总已结算金额,SAR
                   ,sum(nvl(client_fund.account_cash_balance,0)) over(partition by asset_account.account_owner_id)                                                      AS cash_balance_person          -- 用户 总账面结余,SAR
                   ,sum(nvl(client_stock.us_market_value,0)) over(partition by asset_account.account_owner_id)                                                          AS us_investment_person         -- 用户 总美股持仓,SAR
                   ,sum(nvl(client_stock.hk_market_value,0)) over(partition by asset_account.account_owner_id)                                                          AS hk_investment_person         -- 用户 总港股持仓,SAR
                   ,sum(nvl(client_stock.sa_market_value,0)) over(partition by asset_account.account_owner_id)                                                          AS sa_investment_person         -- 用户 总沙股持仓,SAR
                   ,sum(nvl(client_stock.fund_market_value,0)) over(partition by asset_account.account_owner_id)                                                        AS fund_investment_person       -- 用户 总基金持仓,SAR
                   ,sum(nvl(client_stock.account_market_value,0)) over(partition by asset_account.account_owner_id)                                                     AS total_investment_person      -- 用户 总持仓,SAR             -- 用户 总资产
                   ,{hk_rate}                                                                                                                                           AS hk_to_local_rate             -- 港币换汇沙币账面汇率
                   ,{us_rate}                                                                                                                                           AS us_to_local_rate             -- 美元换汇沙币账面汇率
                   ,nvl(client_fund.hk_settled_balance,0)                                                                                                               AS hk_settled_balance           -- 资金号 港币已结算金额,HKD
                   ,nvl(client_fund.us_settled_balance,0)                                                                                                               AS us_settled_balance           -- 资金号 美元已结算金额,USD
                   ,nvl(client_fund.local_settled_balance,0)                                                                                                            AS local_settled_balance        -- 资金号 沙币已结算金额,SAR
                   ,nvl(client_fund.hk_settled_balance_local,0)                                                                                                         AS hk_settled_balance_local     -- 资金号 港币已结算金额换汇,SAR
                   ,nvl(client_fund.us_settled_balance_local,0)                                                                                                         AS us_settled_balance_local     -- 资金号 美元已结算金额换汇,SAR
                   ,sum(nvl(client_fund.hk_settled_balance,0)) over(partition by asset_account.account_owner_id)                                                        AS hk_settled_balance_person    -- 用户 港币已结算金额,HKD
                   ,sum(nvl(client_fund.hk_cash_balance,0)) over(partition by asset_account.account_owner_id)                                                           AS hk_cash_balance_person       -- 用户 港币账面结余,HKD
                   ,sum(nvl(client_fund.us_settled_balance,0)) over(partition by asset_account.account_owner_id)                                                        AS us_settled_balance_person    -- 用户 美元已结算金额,USD
                   ,sum(nvl(client_fund.us_cash_balance,0)) over(partition by asset_account.account_owner_id)                                                           AS us_cash_balance_person       -- 用户 美元账面结余,USD
                   ,sum(nvl(client_fund.hk_settled_balance_local,0)) over(partition by asset_account.account_owner_id)                                                  AS hk_settled_balance_local_person    -- 用户 港币已结算金额换汇,SAR
                   ,sum(nvl(client_fund.hk_cash_balance_local,0)) over(partition by asset_account.account_owner_id)                                                     AS hk_cash_balance_local_person       -- 用户 港币账面结余换汇,SAR
                   ,sum(nvl(client_fund.us_settled_balance_local,0)) over(partition by asset_account.account_owner_id)                                                  AS us_settled_balance_local_person    -- 用户 美元已结算金额换汇,SAR
                   ,sum(nvl(client_fund.us_cash_balance_local,0)) over(partition by asset_account.account_owner_id)                                                     AS us_cash_balance_local_person    -- 用户 美元账面结余换汇,SAR
                   ,sum(nvl(client_fund.local_settled_balance,0)) over(partition by asset_account.account_owner_id)                                                     AS local_settled_balance_person -- 用户 沙币已结算金额,SAR
                   ,sum(nvl(client_fund.local_cash_balance,0)) over(partition by asset_account.account_owner_id)                                                        AS local_cash_balance_person -- 用户 沙币账面结余金额,SAR
                   ,nvl(settle.sar_balance,0)                                                                                                                           AS trade_settle_local_balance   -- 用户 交易结算总金额（SAR）
                   ,nvl(unsettle.sar_balance,0)                                                                                                                         AS trade_unsettle_local_balance -- 用户 交易待结算总金额（SAR）
                   ,nvl(hold.summary_margin_value_local,0)                                                                                                              AS total_mrmv                   -- 用户 持仓摘要mrmv总和(SAR)
            FROM
           (
               SELECT  ds AS init_date
                      ,account_owner_id
                      ,substr(account_owner_id,2) as client_id
                      ,fund_account
               FROM {dws}.{dws_sas_pty_account_base_info_di}
               WHERE ds = '{last_end_date}'
               GROUP BY  ds,account_owner_id,fund_account
           ) asset_account
           LEFT JOIN
           (
               SELECT  client_id
                      ,member_id
               FROM {dws}.{dws_sas_pty_user_info_df}
               GROUP BY  client_id
                        ,member_id
           ) user_info
           ON asset_account.client_id = user_info.client_id
           LEFT JOIN
           (
               SELECT  shq.client_id        -- 实为account_owner_id
                      ,shq.capital_account
                      ,SUM(round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)) as account_market_value                      
                      ,SUM(
                        case when shq.exchange_type = 'SA' and shq.item_type=1 then round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)
                        else 0 end
                      ) as sa_market_value
                      ,SUM(
                        case when shq.exchange_type = 'P'  and shq.item_type=1 then round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)
                        else 0 end
                      ) as us_market_value
                      ,SUM(
                        case when shq.exchange_type = 'K'  and shq.item_type=1 then round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)
                        else 0 end
                      ) as hk_market_value
                      ,SUM(
                        case when shq.exchange_type = 'P'  and shq.item_type=3 then round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)
                        else 0 end
                      ) as fund_market_value
                      ,SUM(
                        case when shq.exchange_type = 'SA'  and shq.item_type=1 then shq.marginable_value*IF(shq.money_type='SAR',1,cr.rate)
                        else 0 end
                      ) AS sa_margin_value
                      ,SUM(
                        case when shq.exchange_type = 'P'  and shq.item_type=1 then shq.marginable_value*IF(shq.money_type='SAR',1,cr.rate)
                        else 0 end
                      ) AS us_margin_value
               FROM {ads}.{ads_sa_settlement_stock_holding_qi}  shq
               left join change_rate_01 cr on shq.money_type=cr.origin_currency
               WHERE shq.ds = '{last_mon_date}'
               AND shq.statement_type = 3
               GROUP BY  shq.client_id,shq.capital_account
           ) client_stock
           ON asset_account.account_owner_id = client_stock.client_id and asset_account.fund_account = client_stock.capital_account
           LEFT JOIN
           (
               SELECT  cfd.init_date
                      ,cfd.client_id
                      ,cfd.fund_account
                      ,MAX(cfd.purchase_power_flag) purchase_power_flag
                      ,MAX(cfd.margin_limit)                                                AS margin_limit
                      ,sum(cfd.margin_call*IF(cfd.money_type='SAR',1,cr.rate))              AS account_margin_call       
                      ,SUM(if(cfd.money_type = 'HKD' ,nvl(cfd.margin_call,0),0))            AS hk_margin_call
                      ,SUM(if(cfd.money_type = 'USD' ,nvl(cfd.margin_call,0),0))            AS us_margin_call
                      ,SUM(if(cfd.money_type = 'SAR' ,nvl(cfd.margin_call,0),0))            AS local_margin_call
                      ,sum(round(cfd.money_holding_balance*IF(cfd.money_type='SAR',1,cr.rate),2))    AS account_settled_balance
                      ,sum(round(cfd.current_balance*IF(cfd.money_type='SAR',1,cr.rate),2)) AS account_cash_balance            
                      ,SUM(round(if(cfd.money_type = 'HKD',money_holding_balance,0),2))              AS hk_settled_balance
                      ,SUM(round(if(cfd.money_type = 'HKD',cfd.money_holding_balance*cr.rate,0),2))  AS hk_settled_balance_local
                      ,SUM(round(if(cfd.money_type = 'HKD',cfd.current_balance,0),2))                AS hk_cash_balance
                      ,SUM(round(if(cfd.money_type = 'HKD',cfd.current_balance*cr.rate,0),2))        AS hk_cash_balance_local
                      ,SUM(round(if(cfd.money_type = 'USD',cfd.money_holding_balance,0),2))          AS us_settled_balance
                      ,SUM(round(if(cfd.money_type = 'USD',cfd.money_holding_balance*cr.rate,0),2))  AS us_settled_balance_local
                      ,SUM(round(if(cfd.money_type = 'USD',cfd.current_balance,0),2))                AS us_cash_balance
                      ,SUM(round(if(cfd.money_type = 'USD',cfd.current_balance*cr.rate,0),2))        AS us_cash_balance_local
                      ,SUM(round(if(cfd.money_type = 'SAR',cfd.money_holding_balance,0),2))          AS local_settled_balance
                      ,SUM(round(if(cfd.money_type = 'SAR',cfd.current_balance,0),2))                AS local_cash_balance
                      ,sum(round(cfd.need_settle_in_from_party*IF(cfd.money_type='SAR',1,cr.rate),2)) AS account_unsettled_balance 
                      ,SUM(round(if(money_type = 'HKD',need_settle_in_from_party,0),2))              AS hk_unsettled_balance
                      ,SUM(round(if(money_type = 'USD',need_settle_in_from_party,0),2))              AS us_unsettled_balance
                      ,SUM(round(if(money_type = 'SAR',need_settle_in_from_party,0),2))              AS local_unsettled_balance
               FROM {dws}.{dws_sas_ast_client_fund_inf_di} cfd
               left join change_rate_01 cr on cfd.money_type=cr.origin_currency
               WHERE cfd.ds = '{last_end_date}'
               GROUP BY  cfd.client_id
                        ,cfd.fund_account
                        ,cfd.init_date
           ) client_fund
           ON asset_account.client_id = client_fund.client_id and asset_account.fund_account = client_fund.fund_account
           LEFT JOIN
           (
                SELECT  client_id
                       ,fund_account
                       ,from_unixtime(unix_timestamp(MAX(margin_limit_expiry_date),'yyyymmdd'),'yyyy-mm-dd') margin_limit_expiry_date
                FROM
                (
                    SELECT  client_id
                           ,fund_account
                           ,margin_limit
                           ,margin_limit_expiry_date
                    FROM {dws}.{dws_sas_ast_client_fund_inf_di}
                    WHERE ds = '{last_end_date}'
                    AND money_type = 'SAR'
                   and money_account_category=2
                ) a
                GROUP BY  client_id,fund_account
           ) client_fund_sadate  ON asset_account.client_id = client_fund_sadate.client_id and asset_account.fund_account = client_fund_sadate.fund_account
           LEFT JOIN
           (/* 沙特资金账户生效中的融资合约的 交易额度与合约类型 */
               SELECT  client_id
                    ,fund_account
                    ,SUM(margin_limit)                         AS margin_limit_sa   -- log:20240317:去除margin_status = 2取值
                    ,MAX(margin_type)                          AS margin_type
               FROM
               (
                    SELECT  client_id
                          ,fund_account
                          ,margin_limit
                          ,margin_type
                          ,margin_status
                    FROM {dws}.{dws_sas_ast_client_fund_inf_di}
                    WHERE ds = '{last_end_date}'
                    AND money_type = 'SAR'
                    and money_account_category=2
               ) a
               GROUP BY  client_id,fund_account
           ) client_fund_sa ON asset_account.client_id = client_fund_sa.client_id and asset_account.fund_account = client_fund_sa.fund_account
           LEFT JOIN
           (/* 取BSS柜台美市资金账户，币种=USD的钱包的融资限额。如果是cash账户，则为0 */
                SELECT  a.client_id
                       ,a.fund_account
                       ,SUM(margin_limit) AS margin_limit
                FROM
                (
                    SELECT  client_id
                           ,fund_account
                           ,margin_limit
                    FROM {dws}.{dws_sas_ast_client_fund_inf_di}
                    WHERE ds = '{last_end_date}'
                    AND money_type = 'USD'
                ) a
                INNER JOIN
                (
                    SELECT  client_id
                           ,fund_account
                    FROM {dws}.{dws_sas_pty_account_base_info_di}
                    WHERE ds = '{last_end_date}'
                    AND money_account_category = 2      -- 1-C,2-M,3-Comp
                ) b
                ON a.fund_account = b.fund_account
                GROUP BY  a.client_id,a.fund_account
           ) client_fund_us ON asset_account.client_id = client_fund_us.client_id and asset_account.fund_account = client_fund_us.fund_account
           LEFT JOIN
           (
               SELECT  account_owner_id
                      ,SUM(case when entrust_bs in (1,3) then -sar_balance when entrust_bs in (2,4) then sar_balance else 0 end) sar_balance
                   FROM {ads}.{ads_sa_settlement_trade_all_qi}
                   WHERE ds = '{last_mon_date}'
                   AND statement_type = 3
                   AND data_type = 2
                   GROUP BY  account_owner_id

           ) settle
           ON asset_account.account_owner_id = settle.account_owner_id
           LEFT JOIN
           (
               SELECT  account_owner_id
                      ,SUM(case when entrust_bs in (1,3) then -sar_balance when entrust_bs in (2,4) then sar_balance else 0 end) sar_balance
                   FROM {ads}.{ads_sa_settlement_trade_all_qi}
                   WHERE ds = '{last_mon_date}'
                   AND statement_type = 3
                   AND data_type = 3
                   GROUP BY  account_owner_id
           ) unsettle
           ON asset_account.account_owner_id = unsettle.account_owner_id
           LEFT JOIN
           (
               SELECT
                   client_id
                   ,sum(summary_market_value_local) summary_market_value_local
                   ,sum(summary_margin_value_local) summary_margin_value_local
               FROM
               (
                   SELECT
                          client_id
                          ,capital_account
                          ,exchange_type
                          ,MAX(summary_market_value_local) summary_market_value_local
                          ,MAX(summary_margin_value_local) summary_margin_value_local
                   FROM {ads}.{ads_sa_settlement_stock_holding_qi}
                   WHERE ds = '{last_mon_date}'
                   AND statement_type = 3
                   GROUP BY  client_id,capital_account,exchange_type
               ) a group by client_id
           ) hold
           ON asset_account.account_owner_id = hold.client_id
       ) a
      LEFT JOIN
       (
           SELECT  shq.client_id        -- 实为account_owner_id
                  ,SUM(round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)) as last_investment_person                      
                  ,SUM(
                    case when shq.exchange_type = 'SA' and shq.item_type=1 then round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)
                    else 0 end
                  ) as last_local_investment_person
                  ,SUM(
                    case when shq.exchange_type = 'P'  and shq.item_type=1 then round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)
                    else 0 end
                  ) as last_us_investment_person
                  ,SUM(
                    case when shq.exchange_type = 'K'  and shq.item_type=1 then round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)
                    else 0 end
                  ) as last_hk_investment_person
                  ,SUM(
                    case when shq.exchange_type = 'P'  and shq.item_type=3 then round(shq.market_value*IF(shq.money_type='SAR',1,cr.rate),2)
                    else 0 end
                  ) as last_fund_investment_person
           FROM {ads}.{ads_sa_settlement_stock_holding_qi} shq
           left join change_rate_02 cr on shq.money_type=cr.origin_currency
           WHERE shq.ds = '{last_2_mon_date}'
           AND shq.statement_type = 3
           GROUP BY  shq.client_id
       ) last_qut_stock
       on a.account_owner_id = last_qut_stock.client_id
       left join 
       (
           SELECT  
                cfd.client_id
                ,sum(round(cfd.current_balance*IF(cfd.money_type='SAR',1,cr.rate),2))    AS last_settled_balance_person            
                ,SUM(round(if(cfd.money_type = 'HKD',cfd.current_balance*cr.rate,0),2))  AS last_hk_settled_balance_person
                ,SUM(round(if(cfd.money_type = 'USD',cfd.current_balance*cr.rate,0),2))  AS last_us_settled_balance_person
                ,SUM(round(if(cfd.money_type = 'SAR',cfd.current_balance,0),2))          AS last_local_settled_balance_person
           FROM {dws}.{dws_sas_ast_client_fund_inf_di} cfd
           left join change_rate_02 cr on cfd.money_type=cr.origin_currency
           WHERE cfd.ds = '{last_2_end_date}'
           GROUP BY  cfd.client_id
      ) last_qut_fund
      on a.client_id = last_qut_fund.client_id
      left join
      (-- 每个用户每个资金号每个币种的最后一条转后结余进行汇总
        SELECT
            icq.account_owner_id
            ,sum(round(icq.local_cash_balance,2)) as cashmovement_total_person
        
        FROM
        (
            select
                account_owner_id
                ,local_cash_balance
                ,row_number() over(partition by account_owner_id,capital_account,money_type order by money_type desc,capital_account desc,init_date desc,settle_date desc,reference desc) as rn
            from {ads}.{ads_sa_statement_client_cashmovement_qi}
            where  ds = '{last_mon_date}'
        ) icq
        where icq.rn=1
        GROUP BY  icq.account_owner_id
      ) cmq
      on cmq.account_owner_id=a.account_owner_id
     '''






    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(exchange_rate_sql).createOrReplaceTempView("change_rate_01")
    spark.sql(last2_exchange_rate_sql).createOrReplaceTempView("change_rate_02")
    spark.sql(extract_sql)



main()
