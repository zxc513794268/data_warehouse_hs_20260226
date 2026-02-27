#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_bss_report_cash_balance_summary_di.py
# Program Version       : V1.00
# Function Description  : ads Development Script
# Business Description  : sahm-No.4 report,Cash balance summary report, displaying information of all currencies for each customer, only looking at money, regardless of market
# Parameter Description : 
# Execution Frequency   ：DAY
# Author                : Jacci.xie
# Create Date           : 2023-03-02
# Data Source           : dws_sas_ast_client_fund_inf_di,dws_sas_ast_client_stock_inf_di,dwd_sas_pty_adviser_account_owner_log_di,dwd_sas_pty_adviser_di,dim_sa_pub_settle_exchange_rate_df,dws_sas_pty_account_base_info_di,dws_sas_pty_user_info_df
# Log                   :
#**************************************************************************************************
# CREATE EXTERNAL TABLE sahm_ads.ads_sa_bss_report_cash_balance_summary_di (
#  agent                     STRING         COMMENT  '经纪人'
# ,report_date               INT            COMMENT  '报表日期'
# ,account_owner_id          BIGINT         COMMENT  '客户ID'
# ,account_owner_code        STRING         COMMENT  '客户编号'
# ,account_asset_id          BIGINT         COMMENT  '资产ID'
# ,account_asset_code        STRING         COMMENT  '资产编号'
# ,base_money_account_id     BIGINT         COMMENT  '资金号'
# ,org_flag                  STRING         COMMENT  '客户类别'
# ,main_flag                 STRING         COMMENT  '主副标志'
# ,asset_status              STRING         COMMENT  '客户资金账号状态'
# ,account_owner_name        STRING         COMMENT  '客户名'
# ,english_name              STRING         COMMENT  '英文名'
# ,chinese_name              STRING         COMMENT  '中文名'
# ,account_category          STRING         COMMENT  '客户类别'
# ,Product                   STRING         COMMENT  '沙特合约产品类型：FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3'
# ,money_type                STRING         COMMENT  '币种:sar,usd,hkd'
# ,currency_code_value       STRING         COMMENT  '币种:32,4,2'
# ,available_balance          decimal(32,9)  COMMENT  '已交收金额'
# ,settle_t1_amount           decimal(32,9)  COMMENT  'T+1结余'
# ,settle_t2_amount           decimal(32,9)  COMMENT  'T+2结余'
# ,settle_tn_amount           decimal(32,9)  COMMENT  'T+N结余'
# ,net_balance                decimal(32,9)  COMMENT  '账面余额=可用余额+冻结金额'
# ,payable                    decimal(32,9)  COMMENT  '利息'
# ,receivable                 decimal(32,9)  COMMENT  '罚息'
# ,unclear_cheque             decimal(32,9)  COMMENT  '冻结支票金额'
# ,frozen_fund                decimal(32,9)  COMMENT  '在途冻结金额，除了交易冻结'
# ,credit_limit               decimal(32,9)  COMMENT  '交易额度、透支额度'
# ,market_value               decimal(32,9)  COMMENT  '证券市值'
# ,long_market_value          decimal(32,9)  COMMENT  '多头持仓证券市值'
# ,short_market_value         decimal(32,9)  COMMENT  '卖空持仓市值'
# ,fund_market_value          decimal(32,9)  COMMENT  '基金持仓市值'
# ,bond_market_value          decimal(32,9)  COMMENT  '债券持仓市值'
# ,net_equity                 decimal(32,9)  COMMENT  '净值资产 = 账面余额 + 证券持仓市值（包卖空）'
# ,margin_value               decimal(32,9)  COMMENT  '股票的证券市值（不包空头）*抵押率。'
# ,features                   STRING         COMMENT  '辅助信息'
# ,margin_call                decimal(32,9)  COMMENT  '追保金额'
# ,margin_call_penalty        decimal(32,9)  COMMENT  '含罚息追保'
# ,margin_limit               decimal(32,9)  COMMENT  '信用额度，margin额度'
# ,short_sell_receivable      decimal(32,9)  COMMENT  '卖空罚息'
# ,net_asset_value_int        decimal(32,9)  COMMENT  '净资产值'
# ,margin_call_unify          decimal(32,9)  COMMENT  '统一追保金额'
# ,margin_call_penalty_unify  decimal(32,9)  COMMENT  '统一追保金额含罚息'
# ,otc_fund_ratio             decimal(32,9)  COMMENT  '风控比率中场外基金计算调节系数'
# ,created_by  string  comment'创建人'
# ,updated_by  string  comment'更新人'
# ,created_time  timestamp  comment'创建时间'
# ,updated_time  timestamp  comment'更新时间'
# )COMMENT 'sahm-No.4 report,Cash balance summary report, displaying information of all currencies for each customer, only looking at money, regardless of market'
# PARTITIONED BY (
#   ds string)
# ROW FORMAT SERDE 
#   'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
# STORED AS INPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
# OUTPUTFORMAT 
#   'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
# LOCATION
#   's3://sa-hs-onedata-uat/batch/sahm_ads/ads_sa_bss_report_cash_balance_summary_di';
#**************************************************************************************************

from pyspark.sql import SparkSession
import sys
import datetime

def main():
####===================================================================Environment=======================================================================================####
    spark = SparkSession.builder.appName("ads_sa_bss_report_cash_balance_summary_di").enableHiveSupport().getOrCreate()

####====================================================================== Parameter =====================================================================================####
  
#defined variable  
    last_date = str(sys.argv[1])
    last_trade_date = str(sys.argv[1])
    target_table = 'ads_sa_bss_report_cash_balance_summary_di'
    dwd = 'sahm_dwd'
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    #t_dwd_bssjs_asset_money_balance_pat_inc = 'dwd_sas_ast_asset_money_balance_pat_di'
    t_dws_ast_client_fund_inf = ' dws_sas_ast_client_fund_inf_di'
    t_dws_hks_ast_client_stock_inf_di = 'dws_sas_ast_client_stock_inf_di'
    t_dwd_orionbroker_adviser_account_owner_log_inc = 'dwd_sas_pty_adviser_account_owner_log_di'
    t_dwd_orionbroker_adviser_sna = 'dwd_sas_pty_adviser_di'
    #t_dwd_orionbroker_adviser_account_owner_sna = 'dwd_sas_pty_adviser_account_owner_di'
    t_dim_settle_exchange_rate = 'dim_sa_pub_settle_exchange_rate_df'
    t_account_base_info = 'dws_sas_pty_account_base_info_di'
    t_user_info_df = 'dws_sas_pty_user_info_df'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'
    t_client_margin_contract_fee = 'dws_sas_ast_client_margin_contract_fee_di'

#Query variable
    #get exchange rate
    #1 U.S. dollar to Singapore currency exchange rate: us_rate = 1.33*SAR
    #1 Hong Kong dollar to Singapore dollar exchange rate: hk_rate = 0.168*SAR 
    # us_rate = spark.sql(f"select rate from {dim}.{t_dim_settle_exchange_rate} where balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate
    # hk_rate = spark.sql(f"select rate from {dim}.{t_dim_settle_exchange_rate} where balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[0].rate
    # last_trade_date =  spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_date}' and sa_trade_status <> 0 ").collect()[0].trade_date
    last_last_trade_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_trade_date}' and sa_trade_status <> 0 ").collect()[0].trade_date

####=========================================================================SQL==========================================================================================####  
    # pay attention：
    # 1.Need to pay attention to the market value of options   
    # 2.Mortgage market value： margin_value: Confirm the short-selling situation,including short-selling and option situations
    # 3.Whether the short market value shows a negative number needs to be confirmed with the product and the front end

    tmp_exchange_rate = f"""
        SELECT balance_log_date
             , origin_currency
             , rate
        FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
        WHERE balance_log_date = '{last_date}'
          AND data_status = 1
          AND exchange_rate_type = 2
          AND calculate_method = 0
          AND dest_currency = 'SAR';
        """

    tmp_client_stock_inf = f"""
    SELECT stock_account                                                   AS account_asset_id
         , money_type
         , ds
         , SUM(CASE WHEN position_status = 1 THEN market_value ELSE 0 END) AS long_market_value
         , SUM(CASE WHEN position_status = 2 THEN market_value ELSE 0 END) AS short_market_value
         , SUM(margin_value)                                               AS margin_value
         , SUM(CASE
                   WHEN position_status = 1 THEN ABS(margin_init_amount)
                   WHEN position_status = 2 THEN ABS(margin_init_amount)
                   ELSE 0 END)                                             AS margin_init_amount
    FROM {dws}.{t_dws_hks_ast_client_stock_inf_di}
    WHERE ds <= '{last_date}'
      AND ds >= '{last_trade_date}'
    GROUP BY stock_account, money_type, ds
    UNION ALL
    SELECT a.stock_account                                                                                    AS account_asset_id
         , 'all'                                                                                              AS money_type
         , a.ds
         , SUM(case when a.position_status = 1 AND a.money_type = 'SAR' then a.market_value
                    when a.position_status = 1 and a.money_type <> 'SAR' then a.market_value * r.rate
                    else 0 end)                  AS long_market_value
         , SUM(case when a.position_status = 2 AND a.money_type = 'SAR' then a.market_value
                    when a.position_status = 2 and a.money_type <> 'SAR' then a.market_value * r.rate
                    else 0 end)                  AS short_market_value
         -- Mortgage market value:  position_status = 1 long ：market_value*（1-Initial Margin Ratio）  position_status = 2 short market_value*（1-Initial Margin Ratio）, -- SETTLE_MARGIN_RATIO.INIT_MARGIN_RATIO/INIT_SHORT_MARGIN_RATIO
         , SUM(`if`(a.money_type = 'SAR', a.margin_value, a.margin_value * r.rate))                           AS margin_value
         , -- Mortgage market value
         -- position_status = 1 market_value*INIT_MARGIN_RATIO  position_status = 2 ： market_value*INIT_SHORT_MARGIN_RATIO
        SUM(CASE
                WHEN a.position_status = 1 AND a.money_type = 'SAR' THEN 1 * ABS(a.margin_init_amount)
                WHEN a.position_status = 1 AND a.money_type <> 'SAR' THEN r.rate * ABS(a.margin_init_amount)
                WHEN a.position_status = 2 AND a.money_type = 'SAR' THEN ABS(1 * a.margin_init_amount)
                WHEN a.position_status = 2 AND a.money_type <> 'SAR' THEN r.rate * ABS(1 * a.margin_init_amount)
                ELSE 0 END)                                                                                   AS margin_init_amount
    FROM {dws}.{t_dws_hks_ast_client_stock_inf_di} a
        LEFT JOIN tmp_exchange_rate r
    ON a.init_date = r.balance_log_date AND r.origin_currency = a.money_type
    WHERE a.ds <= '{last_date}'
      AND a.ds >= '{last_trade_date}'
    GROUP BY a.stock_account, a.ds;
    """
  
    tmp_asset_money_balance_pat = f"""
    SELECT client_id
         , fund_account                    AS account_asset_id
         , ''                              AS exchange_type
         , money_type                      AS money_type
         , balance_log_date
         , ds
         , margin_type
         , margin_status
         , SUM(money_holding_balance)      AS money_holding_balance
         , SUM(settle_t1_amount)           AS settle_t1_amount
         , SUM(settle_t2_amount)           AS settle_t2_amount
         , SUM(current_balance)            AS money_current_balance -- 当前余额
         , SUM(penalty)                    AS penalty               -- 融资罚息
         , SUM(short_penalty)              AS short_penalty         -- 融券罚息
         , SUM(law_freeze_asset_balance)   AS law_freeze_asset_balance
         , SUM(other_freeze_asset_balance) AS other_freeze_asset_balance
         , MAX(credit_limit)               AS credit_limit
         , SUM(inflated_amount)            AS inflated_amount       -- 虚增资金
         , MAX(margin_limit)               AS margin_limit
         , margin_mode
         , money_account_category
    FROM {dws}.{t_dws_ast_client_fund_inf}
    WHERE ds <= '{last_date}'
      AND ds >= '{last_trade_date}'
      AND ds = balance_log_date
    GROUP BY client_id
           , fund_account
           -- , exchange_type
           , money_type
           , balance_log_date
           , ds
           , margin_type
           , margin_status
           , margin_mode
           , money_account_category
    UNION ALL
    SELECT DISTINCT a.client_id
                  , a.fund_account                                                               AS account_asset_id
                  , 'all'                                                                        AS exchange_type
                  , 'all'                                                                        AS money_type
                  , a.balance_log_date
                  , a.ds
                  , a.margin_type
                  , a.margin_status
                  , SUM(`if`(money_type = 'SAR', a.money_holding_balance, a.money_holding_balance *
                                                                          r.rate))               AS money_holding_balance
                  , 0                                                                            AS settle_t1_amount
                  , 0                                                                            AS settle_t2_amount
                  , SUM(`if`(money_type = 'SAR', a.current_balance, a.current_balance *
                                                                    r.rate))                     AS money_current_balance -- 当前余额
                  , SUM(`if`(money_type = 'SAR', a.penalty, a.penalty * r.rate))                 AS penalty               -- 融资罚息
                  , SUM(`if`(money_type = 'SAR', a.short_penalty, a.short_penalty * r.rate))     AS short_penalty         -- 融券罚息
                  , 0                                                                            AS law_freeze_asset_balance
                  , 0                                                                            AS other_freeze_asset_balance
                  , 0                                                                            AS credit_limit
                  , SUM(`if`(money_type = 'SAR', a.inflated_amount, a.inflated_amount * r.rate)) AS inflated_amount       -- 虚增资金
                  , 0                                                                            AS margin_limit
                  , margin_mode
                  , money_account_category
    FROM {dws}.{t_dws_ast_client_fund_inf} a
        LEFT JOIN tmp_exchange_rate r
    ON a.init_date = r.balance_log_date AND a.money_type = r.origin_currency
    WHERE a.ds <= '{last_date}'
      AND a.ds >= '{last_trade_date}'
      AND a.ds = a.balance_log_date
    GROUP BY a.client_id
           , a.fund_account
           , a.balance_log_date
           , a.ds
           , a.margin_type
           , a.margin_status
           , a.margin_mode
           , a.money_account_category;
    """
  
    #Calculation of uniform purchasing power: margin_call_unify\margin_call_penalty_unify\and the unified purchasing power of each currency :margin_call_unify,margin_call_penalty_unify
    tmp_margin_call_unify = f"""
    SELECT  t.client_id
            ,t.fund_account
            ,CASE WHEN t.purchase_power_flag = 1 AND t.main_flag = 1 
                    THEN greatest(nvl(t.margin_init_amount,0) -nvl(t.net_equity,0) -nvl(t.fund_market_value*t.otc_fund_ratio,0)-nvl(t.inflated_amount,0),0) 
                  ELSE 0 END AS margin_call_unify -- 统一追保金额
            ,CASE WHEN t.purchase_power_flag = 1 AND t.main_flag = 1 
                    THEN greatest(nvl(t.margin_init_amount,0) -nvl(t.net_equity_int,0) -nvl(t.fund_market_value*t.otc_fund_ratio,0)-nvl(t.inflated_amount,0),0) 
                  ELSE 0 END AS margin_call_penalty_unify
      FROM
      (
       SELECT  distinct a.client_id
              ,a.fund_account
              ,a.purchase_power_flag
              ,a.priority_level                                                                                                                    AS main_flag
              ,b.margin_init_amount
              ,c.inflated_amount
              ,nvl(c.money_current_balance,0) + nvl(b.long_market_value,0) + nvl(b.short_market_value,0)                                           AS net_equity -- 净值资产nav
              ,nvl(c.money_current_balance,0)-nvl(c.penalty,0) - nvl(c.short_penalty,0) + nvl(b.long_market_value,0) + nvl(b.short_market_value,0) AS net_equity_int
              ,0                                                                                                                                   AS fund_market_value
              ,0                                                                                                                                   AS otc_fund_ratio
       FROM {dws}.{t_account_base_info} a
       LEFT JOIN tmp_client_stock_inf b
        ON a.fund_account = b.account_asset_id AND a.ds = b.ds AND b.money_type = 'all'
       LEFT JOIN tmp_asset_money_balance_pat c
       ON a.client_id = c.client_id AND a.fund_account = c.account_asset_id AND a.ds=c.ds AND c.money_type = 'all'
       WHERE a.ds >= '{last_trade_date}'
         and a.ds <= '{last_date}'
      )t
    """
  
    insert_sql = f"""
    insert overwrite table {ads}.{target_table} partition(ds)
SELECT distinct t.agent
              ,t.report_date
              ,t.account_owner_id
              ,t.account_owner_code
              ,t.account_asset_id
              ,t.account_asset_code
              ,t.base_money_account_id
              ,t.org_flag
              ,CASE WHEN t.main_flag = 1 THEN 'Y'
                    ELSE 'N' END                                                                            AS main_flag
              ,t.asset_status
              ,t.account_owner_name                                                                         AS account_owner_name
              ,t.english_name
              ,t.chinese_name
              ,CASE WHEN t.account_category = 1 THEN 'C'
                    WHEN t.account_category = 2 THEN 'M'
                    WHEN t.account_category = 3 THEN 'Comp' ELSE t.account_category END                       AS account_category
              ,CASE WHEN t.margin_mode = 1 and t.margin_type = 2 THEN 'MU'
                    WHEN t.margin_mode = 1 and t.margin_type = 3 THEN 'FM'
                    WHEN t.money_type = 'SAR' THEN 'N'
                    ELSE 'NA' end as product
              ,t.money_type
              ,case when t.money_type = 'USD' then 4
                    when t.money_type = 'HKD' then 2
                    when t.money_type = 'SAR' then 32 end as currency_code_value
              ,t.available_balance
              ,t.settle_t1_amount
              ,t.settle_t2_amount
              ,t.settle_tn_amount
              ,t.net_balance
              ,t.payable
              ,t.penalty                                                                                    AS receivable
              ,t.unclear_cheque
              ,t.frozen_fund
              ,t.credit_limit
              ,(t.long_market_value - abs(t.short_market_value) + t.fund_market_value +t.bond_market_value) AS market_value
              ,t.long_market_value
              ,t.short_market_value
              ,t.fund_market_value
              ,t.bond_market_value
              ,t.net_equity -- net_equity = Net Blance+Market Value+Shortsell Market Value
              ,CASE WHEN t.account_category = 1 THEN cast(0 as DECIMAL(32,9))  ELSE cast(t.margin_value as DECIMAL(32,9)) END      AS margin_value
              ,''                                                                                           AS features
              -- 1.cash account  |min（net_balance（int）+inflated_amount，0）|
              -- Non-main fund accounts of customers who have not opened unified purchasing power and customers who have opened unified purchasing power：max(Total Initial Margin - NAV（int）-inflated_amount, 0)
              ,case when t.account_category = 1 then abs(least(nvl(t.net_balance,0)-nvl(t.penalty,0)-nvl(t.short_penalty,0)+nvl(t.inflated_amount,0), 0))
                    when (t.purchase_power_flag <> 1 or (t.purchase_power_flag = 1 and t.main_flag <> 1 )) then greatest(nvl(t.margin_init_amount,0) - nvl(t.net_equity,0) - nvl(t.inflated_amount,0), 0)
                    else cast(0 as DECIMAL(32,9)) end as margin_call
              -- Recovery with penalty interest
              -- 1.cash account    |min（net_balance（int）+inflated_amount，0）|
              -- Non-main fund accounts of customers who have not opened unified purchasing power and customers who have opened unified purchasing power：max(Total Initial Margin - NAV（int）-inflated_amount, 0)
              ,case when t.account_category = 1 then abs(least(nvl(t.net_balance,0)-nvl(t.penalty,0)-nvl(t.short_penalty,0)+nvl(t.inflated_amount,0), 0))
                    when (t.purchase_power_flag <> 1 or (t.purchase_power_flag = 1 and t.main_flag <> 1 )) then greatest(nvl(t.margin_init_amount,0) - nvl(t.net_equity_int,0) - nvl(t.inflated_amount,0), 0)
                    else cast(0 as DECIMAL(32,9)) end as margin_call_penalty
              ,t.margin_limit
              ,t.short_penalty                                                                              AS short_sell_receivable -- 卖空罚息
              ,t.net_equity_int                                                                             AS net_asset_value_int -- 净资产值int
              ,t.margin_call_unify
              ,t.margin_call_penalty_unify
              ,t.otc_fund_ratio
              ,'system'                                                                                     AS created_by
              ,'system'                                                                                     AS updated_by
              ,current_timestamp()                                                                          AS created_time
              ,current_timestamp()                                                                          AS updated_time
              ,'{last_date}'                                                                                AS ds
FROM
    (
        SELECT  distinct nvl(nvl(e.bfo_adviser_account,f.adviser_account),'1000')                                                                    AS agent
                       ,cast(replace(b.balance_log_date,'-','') AS int)                                                                                      AS report_date
                       ,a.account_owner_id                                                                                                                   AS account_owner_id
                       ,a.client_id                                                                                                                          AS account_owner_code
                       ,a.fund_account                                                                                                                       AS account_asset_id
                       ,a.fund_account                                                                                                                       AS account_asset_code
                       ,a.english_name
                       ,a.chinese_name
                       ,f.account_owner_name
                       ,b.money_account_category                                                                                                             AS account_category
                       ,b.margin_type
                       ,b.margin_status
                       ,a.fund_account                                                                                                                       AS base_money_account_id
                       ,a.priority_level                                                                                                                     AS main_flag
                       ,a.org_flag
                       ,a.purchase_power_flag
                       ,a.money_account_status                                                                                                               AS asset_status
                       ,b.money_type
                       ,b.money_holding_balance                                                                                                              AS available_balance
                       ,b.inflated_amount
                       ,nvl(b.settle_t1_amount,0)                                                                                                            AS settle_t1_amount
                       ,nvl(b.settle_t2_amount,0)                                                                                                            AS settle_t2_amount
                       ,0                                                                                                                                    AS settle_tn_amount
                       ,nvl(b.money_current_balance,0)                                                                                                       AS net_balance -- 当前余额
                       ,0                                                                                                                                    AS payable -- 这个字段，后端开发确认已废弃
                       ,b.short_penalty
                       ,b.penalty
                       ,0                                                                                                                                    AS unclear_cheque
                       ,b.law_freeze_asset_balance + b.other_freeze_asset_balance                                                                            AS frozen_fund -- 在途冻结金额，除了交易冻结
                       ,b.credit_limit
                       ,nvl(c.long_market_value,0)                                                                                                           AS long_market_value
                       ,nvl(c.short_market_value,0)                                                                                                          AS short_market_value
                       ,nvl(b.money_current_balance,0) + nvl(c.long_market_value,0) - abs(nvl(c.short_market_value,0))                                       AS net_equity -- 净值资产nav
                       ,nvl(b.money_current_balance,0)-nvl(penalty,0) - nvl(short_penalty,0) + nvl(c.long_market_value,0) - abs(nvl(c.short_market_value,0)) AS net_equity_int -- 带int的nav
                       ,nvl(c.margin_value,0)                                                                                                                AS margin_value -- 总抵押市值
                       ,nvl(c.margin_init_amount,0)                                                                                                          AS margin_init_amount -- 总初始保证金
                       ,0                                                                                                                                    AS fund_market_value -- 基金总市值
                       ,0                                                                                                                                    AS bond_market_value -- 债券总市值
                       ,0                                                                                                                                    AS otc_fund_ratio
                       ,b.margin_limit
                       ,`if`(b.money_type = 'SAR', d.margin_call_unify, d.margin_call_unify / r.rate)                                                        AS margin_call_unify
                       ,`if`(b.money_type = 'SAR', d.margin_call_penalty_unify, d.margin_call_penalty_unify / r.rate)                                        AS margin_call_penalty_unify
                       ,b.margin_mode
        FROM {dws}.{t_account_base_info} a
            JOIN tmp_asset_money_balance_pat b
        ON a.client_id = b.client_id AND a.fund_account = b.account_asset_id AND a.ds = b.ds AND b.money_type <> 'all'
            left join tmp_exchange_rate r
            on b.balance_log_date = r.balance_log_date and b.money_type = r.origin_currency
            LEFT JOIN tmp_client_stock_inf c
            ON b.account_asset_id = c.account_asset_id AND b.ds = c.ds AND b.money_type = c.money_type
            LEFT JOIN tmp_margin_call_unify d
            ON a.fund_account = d.fund_account AND a.client_id = d.client_id
            -- Find historical broker-client binding relationships
            LEFT JOIN
            (
            SELECT  w.bfo_adviser_account
            ,w.end_adviser_account
            ,w.client_id
            ,concat(substr(w.last_operation_date,1,4),'-',substr(w.last_operation_date,5,2),'-',substr(w.last_operation_date,7,2)) AS last_operation_date
            ,concat(substr(w.operation_date,1,4),'-',substr(w.operation_date,5,2),'-',substr(w.operation_date,7,2))                AS operation_date
            FROM
            (
            SELECT  b.adviser_account                                                                                                AS bfo_adviser_account
            ,c.adviser_account                                                                                                AS end_adviser_account
            ,substr(a.account_owner_id,2)                                                                                     AS client_id
            ,lag(a.operation_date,1,'20000101') over(partition by substr(a.account_owner_id,2) ORDER BY a.operation_date asc) AS last_operation_date
            ,a.operation_date
            FROM {dwd}.{t_dwd_orionbroker_adviser_account_owner_log_inc} a
            JOIN {dwd}.{t_dwd_orionbroker_adviser_sna} b
            ON a.bfo_adviser_id = b.id AND b.ds = '{last_date}'
            JOIN {dwd}.{t_dwd_orionbroker_adviser_sna} c
            ON a.end_adviser_id = c.id AND  c.ds = '{last_date}'
            )w
            )e
            ON a.client_id = e.client_id AND b.balance_log_date >= e.last_operation_date AND b.balance_log_date < e.operation_date
            -- The latest binding relationship between broker and client
            LEFT JOIN {dws}.{t_user_info_df} f on a.client_id = f.client_id
        -- LEFT JOIN {dws}.{t_client_margin_contract_fee} g on a.fund_account = g.fund_account and a.ds = g.ds and g.margin_status <> 5 and g.margin_start_date <= replace('{last_date}','-','') and nvl(g.margin_rescind_date,g.margin_end_date)>= replace('{last_date}','-','')
        WHERE a.ds >= '{last_trade_date}'
          and a.ds <= '{last_date}'
    )t
    """

####==========================================================================Code===========================================================================================####

    # Create temporary view  
    spark.sql(tmp_exchange_rate).createOrReplaceTempView("tmp_exchange_rate")
    spark.sql(tmp_client_stock_inf).createOrReplaceTempView("tmp_client_stock_inf")
    spark.sql(tmp_asset_money_balance_pat).createOrReplaceTempView("tmp_asset_money_balance_pat")
    spark.sql(tmp_margin_call_unify).createOrReplaceTempView("tmp_margin_call_unify")
    #spark.sql(insert_sql).createOrReplaceTempView("insert_sql")
    
    # Load partition data
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #spark.sql("select * from insert_sql limit 1").show()
    spark.sql(insert_sql)

if __name__ == '__main__':
    main()
