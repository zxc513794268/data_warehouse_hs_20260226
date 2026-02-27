#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_settlement_portfolio_overview_qi.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 统一结单客户资产概况表
# Parameter Description :
# Execution Frequency   ：QUARTER
# Author                : @Byron.wu
# Create Date           : 2025-05-29
# Data Source           :
# Log                   :
# 2025-05-29 : 多币种接入动态展示新增表
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    spark = SparkSession.builder.appName("ads_sa_settlement_portfolio_overview_qi").enableHiveSupport().getOrCreate()

    # User-defined  variable
    target_table = "ads_sa_settlement_portfolio_overview_qi"
    last_date = str(sys.argv[1])
    quarter_choose = str(sys.argv[2]) if len(sys.argv) > 2 else ''
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    dwd = 'sahm_dwd'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    dws_sas_ast_client_fund_inf_di = 'dws_sas_ast_client_fund_inf_di'
    ads_sa_settlement_stock_holding_qi = 'ads_sa_settlement_stock_holding_qi'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    # 数仓人工维护特殊文本翻译维表
    dim_sa_pub_translation_value_df = 'dim_sa_pub_translation_value_df'

    # last_mon_date-季结单所在季度最后一天,last_end_date-跑结单取数最后一个日期,last_summary_date-本次季节单上一份季度结单数据日期
    if quarter_choose == "cur":
        print("执行当前季度结单跑数")
        last_mon_date = \
        spark.sql(f"select last_day(add_months(trunc('{last_date}','QUARTER'),2))  as last_mon_date  ").collect()[
            0].last_mon_date
        # 当前季度最近一个营业日
        last_end_date = last_date
        last_summary_date = \
        spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1)  as last_summary_date  ").collect()[
            0].last_summary_date
    else:
        print("执行上一个季度结单跑数")
        last_mon_date = spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1)  as last_mon_date  ").collect()[
            0].last_mon_date
        # 季度最后一个营业日
        last_end_date = spark.sql(
            f"SELECT max(trade_date)  as last_end_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
            0].last_end_date
        last_summary_date = \
        spark.sql(f"select last_day(add_months(trunc('{last_date}','QUARTER'),-2))  as last_summary_date  ").collect()[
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

    author = 'system'
    all_date_map = {'last_mon_date': f'{last_mon_date}'
        , 'last_end_date': f'{last_end_date}'
        , 'last_summary_date': f'{last_summary_date}'
        , 'last_balance_date': f'{last_balance_date}'
        , 'last_2_mon_date': f'{last_2_mon_date}'
        , 'last_2_end_date': f'{last_2_end_date}'
        }

    print("【季度结单任务特殊日期】" + str(all_date_map))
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
    # 获取账面结余数据,保留两位有效小数位
    cash_sql = f"""
    with all_user_data as 
    (
        SELECT  a.ds                         AS init_date
               ,a.account_owner_id
               ,substr(a.account_owner_id,2) AS client_id
               ,fund_account
        FROM {dws}.{dws_sas_pty_account_base_info_di} a 
        WHERE a.ds = '{last_end_date}'
        GROUP BY  a.ds
                 ,a.account_owner_id
                 ,a.fund_account
    ),user_cash as 
    (
        SELECT
             t.client_id
            ,t.money_type                         as money_type
            ,max(t.exchange_rate)                 as exchange_rate
            ,sum(t.original_amount)               as original_amount
            ,sum(t.total_dest_equivalent)         as total_dest_equivalent   
        FROM 
        (
            SELECT
                 t.client_id
                ,t.fund_account
                ,t.money_type                                                                   as money_type
                ,IF(t.money_type='SAR',1,max(change_rate.rate))                                 as exchange_rate
                ,sum(t.current_balance)                                                         as original_amount
                ,sum(round(t.current_balance*IF(t.money_type='SAR',1,change_rate.rate),2))      as total_dest_equivalent   
            FROM {dws}.{dws_sas_ast_client_fund_inf_di} t
            join all_user_data on all_user_data.client_id=t.client_id and all_user_data.fund_account=t.fund_account
            left join change_rate on t.money_type=change_rate.origin_currency
            WHERE t.ds = '{last_end_date}'
            GROUP BY  t.client_id,t.fund_account,t.money_type
        ) t
        GROUP BY  t.client_id,t.money_type
    ),last_fund as 
    (
        SELECT
             t.client_id
            ,t.money_type                                   as money_type
            ,max(t.exchange_rate)                           as exchange_rate
            ,sum(t.previous_total_dest_equivalent)          as previous_total_dest_equivalent   
        FROM 
        (
            SELECT  
                t.client_id
                ,t.fund_account
                ,t.money_type                                                           as money_type
                ,max(last_change_rate.rate)                                             as exchange_rate
                ,sum(round(t.current_balance*IF(t.money_type='SAR',1,last_change_rate.rate),2)) as previous_total_dest_equivalent
            FROM {dws}.{dws_sas_ast_client_fund_inf_di} t
            join all_user_data on all_user_data.client_id=t.client_id and all_user_data.fund_account=t.fund_account
            left join last_change_rate
            on last_change_rate.origin_currency = t.money_type
            WHERE t.ds = '{last_2_end_date}'
            GROUP BY  t.client_id,t.fund_account,t.money_type
        ) t
        GROUP BY  t.client_id,t.money_type
    )
    SELECT 
         abid. init_date
        ,abid.account_owner_id
        ,abid.client_id
        ,row_number() over(partition by abid.client_id order by 
            CASE 
                WHEN abid.money_type = 'SAR'   THEN 2
                WHEN abid.money_type = 'USD'   THEN 3
                ELSE 4 END,abid.money_type
            )+2001                                                                       as script_no
        ,abid.money_type                                                                 as script_type
        ,abid.money_type                                                                 as money_type
        ,coalesce(change_rate.rate,0)                                                    as exchange_rate
        ,ROUND(coalesce(user_cash.original_amount,0),2)                                  as original_amount
        ,ROUND(coalesce(user_cash.total_dest_equivalent,0),2)                            as total_dest_equivalent
        ,ROUND(coalesce(last_fund.previous_total_dest_equivalent,0),2)                   as previous_total_dest_equivalent
        ,case when  coalesce(user_cash.money_type,'SAR')<>'SAR' and user_cash.exchange_rate is null then 1
            when coalesce(last_fund.money_type,'SAR')<>'SAR' and last_fund.exchange_rate is null then 2 
            else 0 end as rate_issue
    FROM
    (
        SELECT  distinct
                a.init_date
                ,a.account_owner_id
                ,a.client_id
                ,explode(concat(array('USD','SAR'),coalesce(b.ar_money_type,array()), coalesce(c.ar_money_type,array())))          AS money_type
        FROM (select distinct init_date,account_owner_id ,client_id from all_user_data) a 
        left join (select client_id,collect_set(money_type) as ar_money_type from user_cash group by client_id) b 
        on a.client_id = b.client_id
        left join (select client_id,collect_set(money_type) as ar_money_type from last_fund group by client_id) c 
        on a.client_id = c.client_id
    ) abid
    left join user_cash on abid.client_id = user_cash.client_id and abid.money_type = user_cash.money_type
    left join last_fund on abid.client_id = last_fund.client_id and abid.money_type = last_fund.money_type
    left join change_rate on abid.money_type=change_rate.origin_currency
    where  !(abid.money_type not in ('USD','SAR')
        and coalesce(user_cash.original_amount,0)=0 
        and coalesce(last_fund.previous_total_dest_equivalent,0)=0
    )
    """
    # 获取投资持仓市值数据,保留两位有效小数位
    stock_sql = f"""
    SELECT 
        abid.init_date
        ,abid.account_owner_id
        ,abid.client_id
        ,abid.script_no                                                             as script_no
        ,abid.script_type                                                           as script_type
        ,''                                                                         as money_type
        ,case when abid.script_type='Market Value' then 0 else client_stock.exchange_rate   end as exchange_rate
        ,0                                                                          as original_amount
        ,ROUND(coalesce(client_stock.total_dest_equivalent,0),2)                    as total_dest_equivalent
        ,ROUND(coalesce(last_stock.previous_total_dest_equivalent,0),2)             as previous_total_dest_equivalent
        ,coalesce(client_stock.rate_issue,0)+coalesce(last_stock.rate_issue,0)      as rate_issue
    FROM
    (
        SELECT  a.ds                         AS init_date
               ,a.account_owner_id
               ,substr(a.account_owner_id,2) AS client_id
               ,t.type_struct.col2           AS script_no
               ,t.type_struct.col1           AS script_type
        FROM {dws}.{dws_sas_pty_account_base_info_di} a 
        LATERAL VIEW EXPLODE(array( 
            struct('SA Stocks', 3002)
            , struct('US Stocks', 3003)
            , struct('HK Stocks', 3004)
            , struct('Funds', 3005) 
            )
        ) t AS type_struct
        WHERE a.ds = '{last_end_date}'
        GROUP BY  a.ds
                 ,a.account_owner_id
                 ,t.type_struct
    ) abid
    left join 
    (
        SELECT  t.client_id         as account_owner_id     -- 实为account_owner_id
                ,case 
                    when  t.exchange_type='Funds' then 'Funds'
                    when t.exchange_type='P' then  concat('US',' ','Stocks') 
                    when t.exchange_type='K' then  concat('HK',' ','Stocks') 
                    else concat(t.exchange_type,' ','Stocks') end   as script_type
                ,SUM(round(t.market_value*t.rate,2))                         as total_dest_equivalent
                ,max(t.rate)                                        as exchange_rate
                ,max(case when t.rate is null then 1 else 0 end)    as rate_issue 
        FROM (
            SELECT
                a.client_id
                ,IF(a.item_type=3,'Funds',a.exchange_type) as exchange_type
                ,a.money_type
                ,a.market_value
                ,IF(a.money_type='SAR',1,change_rate.rate) as rate
            FROM {ads}.{ads_sa_settlement_stock_holding_qi} a
            join (
             select distinct account_owner_id,fund_account from {dws}.{dws_sas_pty_account_base_info_di}
             where ds = '{last_end_date}'
            ) b on a.client_id=b.account_owner_id and a.capital_account=b.fund_account 
            left join change_rate on a.money_type=change_rate.origin_currency
            WHERE a.ds = '{last_mon_date}'
            AND a.statement_type = 3
        ) t     
        GROUP BY  t.client_id,t.exchange_type
    ) client_stock
    on abid.account_owner_id=client_stock.account_owner_id and abid.script_type=client_stock.script_type
    left join
    (
        SELECT  t.client_id                                         as account_owner_id
                ,case 
                    when  t.exchange_type='Funds' then 'Funds'
                    when t.exchange_type='P' then  concat('US',' ','Stocks') 
                    when t.exchange_type='K' then  concat('HK',' ','Stocks') 
                    else concat(t.exchange_type,' ','Stocks') end   as script_type
                ,SUM(round(t.market_value*t.rate,2))                as previous_total_dest_equivalent
                ,max(t.rate)                                        as last_rate
                ,max(case when t.rate is null then 2 else 0 end)    as rate_issue 
        
        FROM (
            SELECT
                a.client_id
                ,IF(a.item_type=3,'Funds',a.exchange_type) as exchange_type
                ,a.money_type
                ,a.market_value
                ,IF(a.money_type='SAR',1,last_change_rate.rate) as rate
            FROM {ads}.{ads_sa_settlement_stock_holding_qi} a
            join (
             select distinct account_owner_id,fund_account from {dws}.{dws_sas_pty_account_base_info_di}
             where ds = '{last_end_date}'
            ) b on a.client_id=b.account_owner_id and a.capital_account=b.fund_account 
            left join last_change_rate on a.money_type=last_change_rate.origin_currency
            WHERE a.ds = '{last_2_mon_date}'
            AND a.statement_type = 3
        ) t     
        GROUP BY  t.client_id,t.exchange_type
    ) last_stock
    on abid.account_owner_id = last_stock.account_owner_id and abid.script_type=last_stock.script_type
    where (coalesce(client_stock.total_dest_equivalent,0)+coalesce(last_stock.previous_total_dest_equivalent,0))<>0
    """
    # 获取Total Cash & Market Value & Net Assets数据,在各类型子项保留两位有效小数位基础上相加,保证Net Assets=Total Cash + Market Value
    summary_sql = f"""
    with  abid as
    (
        SELECT  ds                         AS init_date
               ,account_owner_id
               ,substr(account_owner_id,2) AS client_id
        FROM {dws}.{dws_sas_pty_account_base_info_di} 
        WHERE ds = '{last_end_date}'
        GROUP BY  ds
                 ,account_owner_id
    ),cash_all as 
    (
        select
            account_owner_id
            ,round(sum(total_dest_equivalent),2) as total_dest_equivalent
            ,round(sum(previous_total_dest_equivalent),2) as previous_total_dest_equivalent
        from cash_data
        group by account_owner_id
    ),stock_all as 
    (
        select
            account_owner_id
            ,round(sum(total_dest_equivalent),2) as total_dest_equivalent
            ,round(sum(previous_total_dest_equivalent),2) as previous_total_dest_equivalent
        from stock_data
        group by account_owner_id
    ) 
    select
         ad.init_date
        ,ad.account_owner_id
        ,ad.client_id
        ,ad.script_no
        ,ad.script_type
        ,ad.money_type
        ,ad.exchange_rate
        ,ad.original_amount
        ,ad.total_dest_equivalent
        ,ad.previous_total_dest_equivalent
        ,ad.rate_issue
    from 
    (
        SELECT
             abid.init_date
            ,abid.account_owner_id
            ,abid.client_id
            ,2001           as script_no
            ,'Total Cash'   as script_type
            ,''             as money_type
            ,0              as exchange_rate
            ,0              as original_amount
            ,coalesce(cash_all.total_dest_equivalent,0) as total_dest_equivalent
            ,coalesce(cash_all.previous_total_dest_equivalent,0) as previous_total_dest_equivalent
            ,0              as rate_issue
        from abid
        left join cash_all on abid.account_owner_id=cash_all.account_owner_id
        union all
        SELECT
             abid.init_date
            ,abid.account_owner_id
            ,abid.client_id
            ,3001           as script_no
            ,'Market Value' as script_type
            ,''             as money_type
            ,0              as exchange_rate
            ,0              as original_amount
            ,coalesce(stock_all.total_dest_equivalent,0)            as total_dest_equivalent
            ,coalesce(stock_all.previous_total_dest_equivalent,0)   as previous_total_dest_equivalent
            ,0              as rate_issue
        from abid
        left join stock_all on abid.account_owner_id=stock_all.account_owner_id
        union all
        SELECT
             abid.init_date
            ,abid.account_owner_id
            ,abid.client_id
            ,1001           as script_no
            ,'Net Assets'   as script_type
            ,''             as money_type
            ,0              as exchange_rate
            ,0              as original_amount
            ,coalesce(cash_all.total_dest_equivalent,0)+coalesce(stock_all.total_dest_equivalent,0)  as total_dest_equivalent
            ,coalesce(cash_all.previous_total_dest_equivalent,0)+coalesce(stock_all.previous_total_dest_equivalent,0)  as previous_total_dest_equivalent
            ,0              as rate_issue
        from abid
        left join cash_all on abid.account_owner_id=cash_all.account_owner_id
        left join stock_all on abid.account_owner_id=stock_all.account_owner_id
    ) ad
    """

    extract_sql = f''' 
    INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
    SELECT  '{last_mon_date}'                                          AS init_date
           ,'{last_balance_date}'                                      AS statement_date
           ,user_info.member_id                                        AS member_id
           ,user_info.hs_no                                            AS hs_no
           ,all_client.account_owner_id                                AS account_owner_id
           ,all_client.client_id                                       AS client_id
           ,''                                                         AS capital_account
           ,3                                                          AS statement_type
           ,all_client.script_no                                       AS script_no
           ,all_client.script_type                                     AS script_type
           ,coalesce(ptv.arabic_text,all_client.script_type)           AS script_type_sa
           ,all_client.money_type                                      AS money_type
           ,all_client.exchange_rate                                   AS exchange_rate
           ,all_client.original_amount                                 AS original_amount
           ,all_client.total_dest_equivalent                           AS total_dest_equivalent
           ,all_client.previous_total_dest_equivalent                  AS previous_total_dest_equivalent
           ,all_client.rate_issue                                      AS rate_issue
           ,'{author}'                                                 AS created_by       
           ,'{author}'                                                 AS updated_by              
           ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')      AS created_time               
           ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')      AS updated_time                    
           ,'{last_mon_date}'                                          AS ds
       FROM
       (
        SELECT
            init_date
            ,account_owner_id
            ,client_id
            ,script_no
            ,script_type
            ,money_type
            ,exchange_rate
            ,original_amount
            ,total_dest_equivalent
            ,previous_total_dest_equivalent
            ,rate_issue
        FROM cash_data
        union all
        SELECT
            init_date
            ,account_owner_id
            ,client_id
            ,script_no
            ,script_type
            ,money_type
            ,exchange_rate
            ,original_amount
            ,total_dest_equivalent
            ,previous_total_dest_equivalent
            ,rate_issue
        FROM stock_data
        union all
        SELECT
            init_date
            ,account_owner_id
            ,client_id
            ,script_no
            ,script_type
            ,money_type
            ,exchange_rate
            ,original_amount
            ,total_dest_equivalent
            ,previous_total_dest_equivalent
            ,rate_issue
        FROM summary_data
       ) all_client
       LEFT JOIN 
       (
            SELECT
                distinct
                english_text
                ,arabic_text
            FROM {dim}.{dim_sa_pub_translation_value_df}
            WHERE  source  = 'STATEMENT'
            AND module_group='Portfolio Overview'
       ) ptv ON all_client.script_type = ptv.english_text
       LEFT JOIN
       (
           SELECT  client_id
                  ,member_id
                  ,hs_no
           FROM {dws}.{dws_sas_pty_user_info_df}
           GROUP BY  client_id
                    ,member_id
                    ,hs_no
       ) user_info
       ON all_client.client_id = user_info.client_id
     '''

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(exchange_rate_sql).createOrReplaceTempView("change_rate")
    spark.sql(last2_exchange_rate_sql).createOrReplaceTempView("last_change_rate")
    spark.sql(cash_sql).createOrReplaceTempView("cash_data")
    spark.sql(stock_sql).createOrReplaceTempView("stock_data")
    spark.sql(summary_sql).createOrReplaceTempView("summary_data")
    spark.sql(extract_sql)


main()
