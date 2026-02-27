#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_settlement_stock_holding_qi.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 统一结单客户持仓表
# Parameter Description :
# Execution Frequency   ：MONTH
# Author                : @Phil
# Create Date           : 2023-02-22
# Data Source           : dws_mas_ast_client_stock_inf_di,dws_mas_pty_account_base_info_di,dim_ma_pub_settle_exchange_rate_df
# Log                   :
# 2024-03-17:  1.margin状态由(2,3,4,6)改为(2,3,4),cash由(1,5)改为(1,5,6,7)
# 2025-01-05:  margin_status取值判断改为根据dws_sas_ast_client_fund_inf_di.money_account_category判断
# 2025-05-28:  多币种接入,硬编码换汇改为动态获取汇率
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark import StorageLevel
from pyspark.sql.functions import *
import sys
import datetime


def main():
    spark = SparkSession.builder.appName("ads_sa_settlement_stock_holding_qi").enableHiveSupport().getOrCreate()

    # User-defined  variable
    last_date = str(sys.argv[1])
    quarter_choose = str(sys.argv[2]) if len(sys.argv) > 2  else ''
    target_table = 'ads_sa_settlement_stock_holding_qi'
    ads = 'sahm_ads'
    dws = 'sahm_dws'
    dim = 'sahm_dim'
    dwd = 'sahm_dwd'
    dws_sas_ast_client_stock_inf_di = 'dws_sas_ast_client_stock_inf_di'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    dwd_sas_agt_control_valve_di = 'dwd_sas_agt_control_valve_di'
    dws_sas_ast_client_fund_inf_di = 'dws_sas_ast_client_fund_inf_di'
    dim_sa_pub_stock_basic_inf_df = 'dim_sa_pub_stock_basic_inf_df'
    dwd_sas_trd_statement_holding_info_di = 'dwd_sas_trd_statement_holding_info_di'
    dwd_sas_trd_statement_base_info_di= 'dwd_sas_trd_statement_base_info_di'
    dws_sas_pty_user_info_df= 'dws_sas_pty_user_info_df'


    author = 'system'
    # last_mon_date-季结单所在季度最后一天,last_end_date-跑结单取数最后一个日期,last_summary_date-本次季节单上一份季度结单数据日期
    if quarter_choose == "cur":
        print("执行当前季度结单跑数")
        last_mon_date = spark.sql(f"select last_day(add_months(trunc('{last_date}','QUARTER'),2))  as last_mon_date  ").collect()[
            0].last_mon_date
        # 当前季度最近一个营业日
        last_end_date = last_date
    else:
        print("执行上一个季度结单跑数")
        last_mon_date = spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1)  as last_mon_date  ").collect()[
            0].last_mon_date
        # 季度最后一个营业日
        last_end_date = spark.sql(
            f"SELECT max(trade_date)  as last_end_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
            0].last_end_date
    # last_balance_date-季结单最后一个营业日期
    last_balance_date = spark.sql(
        f"SELECT max(trade_date)  as last_balance_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
        0].last_balance_date
    # last_mon_date = spark.sql(f"select date_sub(trunc('{last_date}','QUARTER'),1)  as last_mon_date  ").collect()[
    #     0].last_mon_date
    # last_end_date = spark.sql(
    #     f"SELECT max(trade_date)  as last_end_date from  {dim}.{dim_sa_pub_trade_date_df} where month_ed_date='{last_mon_date}' and (us_trade_status<>0 or sa_trade_status <> 0 or fund_trade_status <>0 )  ").collect()[
    #     0].last_end_date
    sa_trade_date = spark.sql(
        f"select trade_date from {dim}.{dim_sa_pub_trade_date_df} where trade_date <= '{last_end_date}' and sa_trade_status=1 order by trade_date desc limit 3").rdd.min()[
        0]

    us_trade_date = spark.sql(
        f"select trade_date from {dim}.{dim_sa_pub_trade_date_df} where trade_date <= '{last_end_date}' and us_trade_status=1 order by trade_date desc limit 3").rdd.min()[
        0]
    valve_value = spark.sql(f"select valve_value from {dwd}.{dwd_sas_agt_control_valve_di} where ds = '{last_end_date}' and id=200909 ").collect()[0].valve_value
    # us_rate = spark.sql(
    #     f"select rate from {dim}.{dim_sa_pub_settle_exchange_rate_df} where balance_log_date <= '{last_end_date}' and exchange_rate_type = 2 and origin_money_type = 4 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[
    #     0].rate
    # # print(us_rate)
    # # 1 HKD = 4.56 MYR
    # hk_rate = spark.sql(
    #     f"select rate from {dim}.{dim_sa_pub_settle_exchange_rate_df} where balance_log_date <= '{last_end_date}' and exchange_rate_type = 2 and origin_money_type = 2 and dest_money_type = 32 and calculate_method = 0 order by balance_log_date desc limit 1").collect()[
    #     0].rate

#     view_stock_summary_market_and_margin_value = f"""
#         SELECT  tmp.stock_account
#                ,tmp.summary_market_value_HK
#                ,tmp.summary_market_value_US
#                ,tmp.summary_market_value_SA
#                ,tmp.summary_margin_value_HK
#                ,tmp.summary_margin_value_US
#                ,tmp.summary_margin_value_SA
#                ,tmp.total_init_margin
#               ,tmp.total_init_margin_hk
#                ,tmp.total_init_margin_us
#                ,tmp.total_init_margin_sa
#         FROM
#         (
#             SELECT  a.init_date
#                    ,a.stock_account
#                    ,SUM(a.margin_init_amount) total_init_margin
#                    ,SUM(if(a.exchange_type = 'K',a.margin_init_amount,0)) AS total_init_margin_hk
#                    ,SUM(if(a.exchange_type = 'P',a.margin_init_amount,0)) AS total_init_margin_us
#                    ,SUM(if(a.exchange_type = 'SA',a.margin_init_amount,0)) AS total_init_margin_sa
#                    ,SUM(if(a.exchange_type = 'K',a.market_value,0)) AS summary_market_value_HK
#                    ,SUM(if(a.exchange_type = 'P',a.market_value,0)) AS summary_market_value_US
#                    ,SUM(if(a.exchange_type = 'SA',a.market_value,0)) AS summary_market_value_SA
#                    ,SUM(if(a.exchange_type = 'K',a.margin_value,0)) AS summary_margin_value_HK
#                    ,SUM(if(a.exchange_type = 'P',a.margin_value,0)) AS summary_margin_value_US
#                    ,SUM(if(a.exchange_type = 'SA',a.margin_value,0)) AS summary_margin_value_SA
#             FROM
#             (
#                 SELECT  init_date
#                        ,stock_account
#                        ,margin_init_amount
#                        ,exchange_type
#                        ,market_value
#                        ,margin_value
#                 FROM {dws}.{dws_sas_ast_client_stock_inf_di}
#                 WHERE ds = '{last_end_date}'
#             )a
#             LEFT JOIN {dws}.{dws_sas_pty_account_base_info_di} b
#             ON a.stock_account = b.fund_account AND a.init_date = '{last_end_date}' AND  b.ds = '{last_end_date}'
#             GROUP BY  a.init_date
#                      ,a.stock_account
#         ) tmp
#         """


    exsql = f"""
        INSERT OVERWRITE TABLE {ads}.{target_table} partition(ds)
        SELECT  '{last_mon_date}'                                       AS init_date
               ,'{last_balance_date}'                                   AS statement_date
               ,3                                                       AS statement_type
               ,a.stock_account                                         AS capital_account --资金号
               ,a.exchange_type                                         AS exchange_type   --市场类型
               ,nvl(b.money_account_category,0)                         AS account_category
               ,a.member_id                                             AS member_id       --会员id 
               ,a.account_owner_id                                      AS client_id
               ,a.stock_code                                            AS stock_code   --股票代码
               ,nvl(a.stock_status, 0)                                  AS stock_status -- 股票状态
               ,case when coalesce(e.stock_name_sa,'')<>'' then e.stock_name_sa 
                    else coalesce(a.stock_name,e.stock_name_en)  end AS stock_name   --股票名称
               ,a.stock_name_en --股票名称-英文
               ,a.stock_type    --股票类型
               ,nvl(a.current_quantity,0)                               AS current_share -- 当前数量
               ,nvl(a.money_type,0)                                     AS money_type--币种
               ,case when a.stock_status=2 and  a.exchange_type='SA' and  a.suspens_date<'{sa_trade_date}' then 0 
                     when a.stock_status=2 and  a.exchange_type='P' and  a.position_status=1 and  a.suspens_date<'{us_trade_date}' then 0  
                     when  a.stock_status in (4,5) then 0
                     else nvl(a.last_price,0) end     AS last_price -- 收盘价  
               ,case when a.exchange_type='P' and  a.position_status = 1 and b.money_account_category = 2 then a.init_margin_ratio
                     when a.exchange_type='P' and  a.stock_type=8192 then 1
                     when a.exchange_type='SA' and  d.money_account_category=1 then null     -- LOG:20240317:由(1,4,5,6)改为(1,5,6,7)
                     when a.exchange_type='SA' and d.money_account_category=2 then nvl(a.init_margin_ratio,1)               -- LOG:20240317:由(2,3)改为(2,3,4)
                     else null end                                                              AS  init_margin_ratio   -- 融资保證金比例
               ,if(a.position_status = 2 ,(1+a.init_margin_ratio),null)                         AS short_selling_margin_freeze_ratio --沽空保住金冻结比例
               ,if(a.position_status = 2,nvl(a.market_value,0)*(1+a.init_margin_ratio),null)    AS short_selling_margin_freeze_amount --沽空保住金冻结金额
               ,if(a.position_status = 2 ,a.init_margin_ratio,null) AS init_short_margin_ratio -- 沽空保證金比例
               ,case when b.money_account_category=1 then null 
                    else a.margin_init_amount end AS init_margin_amount--初始保证金
               ,case when a.position_status = 2 and a.stock_type=8192 then null
                     when a.position_status = 2 then  if(a.short_interest_rate=1,{valve_value},a.short_interest_rate)
                     else null end AS short_interest_rate --融券利率
               ,a.market_value_last                                                AS market_value  --市值
               ,case when b.money_account_category=1 then null
                     when a.exchange_type='SA' and  d.money_account_category=1 then null     -- LOG:20240317:由(1,4,5,6)改为(1,5,6,7)
                     when a.exchange_type='SA' and d.money_account_category=2 then nvl(a.margin_value,0)                    -- LOG:20240317:由(2,3)改为(2,3,4)
                     else a.margin_value end                                           AS marginable_value --mrmv
               ,sum(coalesce(a.market_value_last * IF(a.money_type='SAR',1,change_rate.rate),0) ) over(partition by a.stock_account) as summary_market_value_local
               ,sum(case when b.money_account_category=1 then 0
                     when a.exchange_type='SA' and  d.money_account_category=1 then 0        -- LOG:20240317:由(1,4,5,6)改为(1,5,6,7)
                     when a.exchange_type='SA' and d.money_account_category=2 then nvl(a.margin_value* IF(a.money_type='SAR',1,change_rate.rate),0)              -- LOG:20240317:由(2,3)改为(2,3,4)
                     when a.exchange_type='SA' then nvl(a.margin_value,0)
                     when a.exchange_type='P' then nvl(a.margin_value* IF(a.money_type='SAR',1,change_rate.rate),0)
                     when a.exchange_type='K' then nvl(a.margin_value* IF(a.money_type='SAR',1,change_rate.rate),0)
                     else nvl(a.margin_value* IF(a.money_type='SAR',1,change_rate.rate),0) end) over(partition by a.stock_account) as summary_margin_value_local
               ,'{author}'
               ,'{author}'
               ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')
               ,from_unixtime(unix_timestamp(),'yyyy-MM-dd HH:mm:ss')
               ,a.item_type     -- LOG:20240829增加： `item_type` int comment '项目类型：1-股票/2-债券/3-基金'
               ,a.funds_account
               ,'{last_mon_date}' ds
        FROM
        (/* 20240829 新增基金持仓数据 */
            SELECT  exchange_type
                    ,stock_account
                    ,account_owner_id
                    ,member_id
                    ,client_id
                    ,stock_code
                    ,stock_status
                    ,stock_name
                    ,stock_name_en
                    ,stock_type
                    ,current_quantity
                    ,money_type
                    ,last_price
                    ,position_status
                    ,suspens_date
                    ,init_margin_ratio
                    ,short_interest_rate
                    ,market_value

                    ,case
                        when stock_status=2 and  exchange_type='SA' and  suspens_date<'{sa_trade_date}' then 0
                        when stock_status=2 and  exchange_type='P' and  position_status=1 and  suspens_date<'{us_trade_date}' then 0
                        when  stock_status in (4,5) then 0
                        else nvl(market_value,0) end as market_value_last
                    ,margin_value
                    ,margin_init_amount
                    ,1                                          AS item_type
                    ,NULL                                       AS funds_account
            FROM {dws}.{dws_sas_ast_client_stock_inf_di}
            WHERE ds = '{last_end_date}'
            union all 
            SELECT  fund_holding.exchange_type                  as exchange_type
                    ,fund_base_info.base_money_account_id       as stock_account
                    ,user_info.account_owner_id                 as account_owner_id
                    ,user_info.member_id                        as member_id
                    ,user_info.client_id                        as client_id
                    ,fund_holding.stock_code                    as stock_code
                    ,null                                       as stock_status
                    ,fund_holding.stock_name                    as stock_name
                    ,fund_holding.stock_name_en                 as stock_name_en
                    ,fund_holding.stock_type                    as stock_type
                    ,fund_holding.current_quantity              as current_quantity
                    ,fund_holding.money_type                    as money_type
                    ,fund_holding.last_price                    as last_price
                    ,null                                       as position_status
                    ,null                                       as suspens_date
                    ,null                                       as init_margin_ratio
                    ,null                                       as short_interest_rate
                    ,fund_holding.market_value                  as market_value
                    ,fund_holding.market_value                  as market_value_last
                    ,null                                       as margin_value
                    ,null                                       as margin_init_amount
                    ,3                                          as item_type
                    ,fund_holding.funds_account
            FROM 
            (
                SELECT
                    funds_account
                    ,account_number as hs_no
                    ,statement_date
                    ,'P'            as exchange_type
                    ,date_type
                    ,item_code      as stock_code
                    ,item_english   as stock_name_en
                    ,item_chinese   as stock_name
                    ,item_type      as stock_type   -- 基金类型
                    ,ccy            as money_type
                    ,units          as current_quantity
                    ,close_price    as last_price
                    ,market_value   as market_value
                FROM {dwd}.{dwd_sas_trd_statement_holding_info_di}
                where ds='{last_end_date}'
                and date_type=2 -- 结单类型[1:日,2:季]
                and status=1
            ) fund_holding
            left join 
            (
                SELECT
                     account_number as hs_no
                    ,funds_account
                    ,base_money_account_id
                FROM {dwd}.{dwd_sas_trd_statement_base_info_di}
                where ds='{last_end_date}'
                and date_type=2 -- 结单类型[1:日,2:季]
                and status=1
                group by account_number,base_money_account_id,funds_account
            ) fund_base_info
            on fund_holding.funds_account=fund_base_info.funds_account
            left join
            (
                select
                    hs_no
                    ,max(member_id) as member_id
                    ,substr(max(bss_id),2) as client_id
                    ,max(bss_id)    as account_owner_id
                from {dws}.{dws_sas_pty_user_info_df}
                group by hs_no
            ) user_info
            on user_info.hs_no=fund_base_info.hs_no
        ) a
        LEFT JOIN
        (
            SELECT  fund_account
                   ,money_account_category
            FROM {dws}.{dws_sas_pty_account_base_info_di}
            WHERE ds = '{last_end_date}'
        ) b
        ON a.stock_account = b.fund_account
        LEFT JOIN (
            SELECT
             fund_account
             ,max(money_account_category) as money_account_category
            FROM {dws}.{dws_sas_ast_client_fund_inf_di}
            WHERE ds='{last_end_date}' group by fund_account
        ) d ON a.stock_account = d.fund_account
        LEFT JOIN (
            SELECT
             stock_code
             ,stock_name_sa
             ,stock_name_en
             ,exchange_type
            FROM {dim}.{dim_sa_pub_stock_basic_inf_df}
            WHERE ds='{last_end_date}'
        ) e ON a.stock_code = e.stock_code and a.exchange_type=e.exchange_type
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
        ) change_rate 
        on change_rate.origin_currency = a.money_type
    """

    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    # spark.sql(view_stock_summary_market_and_margin_value).createOrReplaceTempView("view_stock_summary_market_and_margin_value")
    spark.sql(exsql)


main()

