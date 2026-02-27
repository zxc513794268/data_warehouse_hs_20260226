#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# Program Name          : ads_sa_data_client_channel_detail_huoke_di.py
# Program Version       : V1.00
# Function Description  : ads层开发脚本
# Business Description  : 获客数据
# Parameter Description :
# Execution Frequency   ：day
# Author                : phil
# Create Date           : 2023/7/21
# Data Source           :dws_sas_pub_user_first_data_df,dws_sas_trd_client_asset_jour_inf_di,dws_sas_trd_client_success_entrust_di,dws_sas_pty_user_info_df,dim_sa_pub_settle_exchange_rate_df,dwd_sas_chn_member_attribution_node_df,dim_sa_pub_market_channel_df,dws_sas_pty_account_base_info_di
# Log                   : @byron.wu 2025-08-27 data优化,过滤无效数据;调整首次交易金额取值
# **************************************************************************************************


import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import *

def main():
    spark = SparkSession.builder.appName("ads_sa_data_client_channel_detail_huoke_di").enableHiveSupport().getOrCreate()

    # 获取传入参数
    in_date = str(sys.argv[1])
    dwd = "sahm_dwd"
    dws = "sahm_dws"
    ads = "sahm_ads"
    dim='sahm_dim'

    target_table = "ads_sa_data_client_channel_detail_huoke_di"
    dws_sas_pub_user_first_data_df = "dws_sas_pub_user_first_data_df"
    dws_sas_trd_client_asset_jour_inf_di = "dws_sas_trd_client_asset_jour_inf_di"
    dws_sas_trd_client_success_entrust_di  = "dws_sas_trd_client_success_entrust_di "
    dws_sas_pty_user_info_df = "dws_sas_pty_user_info_df"
    dwd_sas_chn_member_attribution_node_df = 'dwd_sas_chn_member_attribution_node_df'
    dim_sa_pub_market_channel_df = 'dim_sa_pub_market_channel_df'
    dws_sas_pty_account_base_info_di = 'dws_sas_pty_account_base_info_di'
    dim_sa_pub_trade_date_df = 'dim_sa_pub_trade_date_df'
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    dws_sas_trd_client_trade_success_detail_di='dws_sas_trd_client_trade_success_detail_di'
    # 获取沙股上一个交易日日期
    last_trade_date =spark.sql(f"""
        select max(trade_date) as last_trade_date
        from {dim}.{dim_sa_pub_trade_date_df}
        where trade_date< '{in_date}'
        and sa_trade_status <> '0'
        """).select("last_trade_date").rdd.max()[0]
    # 获取沙股上一个有成交纠正的交易日期
    last_trade_date_sa =spark.sql(f"""
        select case when count(1)>1 then '{last_trade_date}' else null end  as last_trade_date_sa
        from {dws}.{dws_sas_trd_client_trade_success_detail_di}
        where ds='{last_trade_date}'
        and status=7
        """).select("last_trade_date_sa").rdd.max()[0]
    # 获取当天营业日交易数据的美股交易日日期
    last_trade_date_us =spark.sql(f"""
        select min(trade_date) as last_trade_date_us 
        from {dws}.{dws_sas_trd_client_trade_success_detail_di}
        where ds='{in_date}' and exchange_type='P'
        """).select("last_trade_date_us").rdd.max()[0]
    if len(sys.argv) > 2:
        start_date = in_date
        end_date = str(sys.argv[2])
        spark.sql(f"""
        select
            date_add('{start_date}',dateOffset) as init_date
        from( select posexplode(split(space(datediff('{end_date}', '{start_date}')), ' ')) AS (dateOffset, day_offset) ) a
        """).createOrReplaceTempView("date_tb")
    else:
        original_list = [last_trade_date_sa,last_trade_date_us,in_date]
        unique_list = list(set([x for x in original_list if x is not None]))
        spark.createDataFrame([(unique_list,)], ["dates"])\
                .select(explode(col("dates")).alias("init_date"))\
                .createOrReplaceTempView("date_tb")
        start_date = spark.sql("SELECT MIN(init_date) AS start_date FROM date_tb").collect()[0]["start_date"]
        end_date = in_date
    # 获取换汇SAR-乘法-账面汇率数据
    exchange_rate_sar = f"""
    SELECT  origin_currency
            ,rate
            ,balance_log_date
    FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
    WHERE exchange_rate_type = 2
    AND dest_money_type = 32    -- 转为SAR汇率
    AND calculate_method = 0         -- 0-乘法，1-除法
    """
    # 获取换汇USD-除法-账面汇率数据
    exchange_rate_usd = f"""
    SELECT  origin_currency
            ,rate
            ,balance_log_date
    FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
    WHERE exchange_rate_type = 2
    AND dest_money_type = 4    -- 转为USD汇率
    AND calculate_method = 1         -- 0-乘法，1-除法
    """

   #整理用户数据入资产数据包含所属市场
    asset_jour_market=f"""
       select
       asset_jour.client_id,
       asset_jour.fund_account,
       asset_jour.trade_date,
       asset_jour.occur_time,
       asset_jour.money_type,
       -- base.money_account_category=3代表沙股市场,资产需转为沙币.其余代表美股市场，资产转为美元
       case when  base.money_account_category=3 THEN  asset_jour.actual_balance*IF(asset_jour.money_type='SAR',1,ers.rate)
              when base.money_account_category <> 3 THEN  asset_jour.actual_balance/IF(asset_jour.money_type='USD',1,eru.rate)
       ELSE asset_jour.actual_balance END AS actual_balance,
       asset_jour.actual_balance/IF(asset_jour.money_type='USD',1,eru.rate)  as actual_balance_us,
       asset_jour.business_type,
       if(base.money_account_category=3,'SA','P') AS market
       from (
        select
            client_id
            ,fund_account
            ,trade_date
            ,occur_time
            ,money_type
            ,actual_balance
            ,business_type
            ,ds
        from {dws}.{dws_sas_trd_client_asset_jour_inf_di} 
        where ds='{end_date}' and trade_date<='{end_date}'
        )  asset_jour
       left join {dws}.{dws_sas_pty_account_base_info_di} base on  asset_jour.fund_account=base.fund_account  and asset_jour.ds= base.ds
       left join exchange_rate_sar ers on  ers.origin_currency=asset_jour.money_type and ers.balance_log_date=asset_jour.trade_date
       left join exchange_rate_usd eru on  eru.origin_currency=asset_jour.money_type and eru.balance_log_date=asset_jour.trade_date
    """
    # 获取当天累计转入股用户数据
    trans_balance_day = f"""
    SELECT  client_id
           ,SUM(trans_balance)    AS trans_balance_day
           ,SUM(sa_trans_balance) AS sa_trans_balance_day
           ,SUM(us_trans_balance) AS us_trans_balance_day
           ,trans_date
    FROM
    (
        SELECT  client_id
               ,substr(occur_time,1,10)            AS trans_date
               ,occur_time
               ,actual_balance_us                  AS trans_balance
               ,if(market = 'SA',actual_balance,0) AS sa_trans_balance
               ,if(market = 'P',actual_balance,0)  AS us_trans_balance
        FROM asset_jour_market
        WHERE business_type = 3 
    ) t
    GROUP BY  client_id
             ,trans_date
         """

    # 获取首次转入股用户数据,改用DENSE_RANK排序
    trans_balance_first = f"""
          select  client_id,
                  min(trade_date) as trans_date,
                  sum(actual_balance_us) as trans_balance
             from (select client_id,
                          money_type,
                          trade_date,
                          occur_time,
                          actual_balance_us,
                          DENSE_RANK() over(partition by client_id order by occur_time asc) as rank
                     from  asset_jour_market
                    where business_type = 3
                    ) c
            where rank=1
            group by client_id
            ;
        """

    # 获取沙股&美股首次转入股用户数据,改用DENSE_RANK排序
    trans_balance_first_market = f"""
    SELECT  client_id
           ,MIN(case WHEN market = 'SA' THEN trade_date end)     AS trans_date_sa
           ,SUM(case WHEN market = 'SA' THEN actual_balance end) AS trans_balance_sa
           ,MIN(case WHEN market = 'P' THEN trade_date end)      AS trans_date_us
           ,SUM(case WHEN market = 'P' THEN actual_balance end)  AS trans_balance_us
    FROM
    (
        SELECT  client_id
               ,market
               ,money_type
               ,trade_date
               ,occur_time
               ,actual_balance
               ,DENSE_RANK() over(PARTITION BY client_id ORDER BY  market,occur_time ASC) AS rank
        FROM asset_jour_market
        WHERE business_type = 3 
    ) c
    WHERE rank = 1
    GROUP BY  client_id
    """
    # # 获取美股首次转入股用户数据
    # trans_balance_first_us = f"""
    #       select  c.client_id,
    #               substr(c.occur_time,1,10) as trans_date,
    #               c.occur_time,
    #               actual_balance as trans_balance
    #          from (select client_id,
    #                       money_type,
    #                       occur_time,
    #                       actual_balance,
    #                       row_number() over(partition by client_id order by occur_time asc) as rank
    #                  from  asset_jour_market
    #                 where business_type = 3 and market='P'
    #                 ) c
    #         where rank=1;
    #     """
    # 获取首次入金用户数据,改用DENSE_RANK排序
    deposit_balance_first = f"""
          select  client_id,
                  min(trade_date) as deposit_date,
                  sum(actual_balance_us) as deposit_balance
             from (select client_id,
                          money_type,
                          trade_date,
                          occur_time,
                          actual_balance_us,
                          DENSE_RANK() over(partition by client_id order by occur_time asc) as rank
                     from  asset_jour_market
                    where business_type = 1
                    ) c
            where rank=1 group by client_id
        """

    # 获取沙股&美股首次入金用户数据,改用DENSE_RANK排序
    deposit_balance_first_market = f"""
    SELECT  client_id
           ,MIN(case WHEN market = 'SA' THEN trade_date end)     AS deposit_date_sa
           ,SUM(case WHEN market = 'SA' THEN actual_balance end) AS deposit_balance_sa
           ,MIN(case WHEN market = 'P' THEN trade_date end)      AS deposit_date_us
           ,SUM(case WHEN market = 'P' THEN actual_balance end)  AS deposit_balance_us
    FROM
    (
        SELECT  client_id
               ,market
               ,money_type
               ,occur_time
               ,trade_date
               ,actual_balance
               ,DENSE_RANK() over(PARTITION BY client_id ORDER BY  market,occur_time ASC) AS rank
        FROM asset_jour_market
        WHERE business_type = 1 
    ) c
    WHERE rank = 1
    GROUP BY  client_id
    """
    # 获取美股首次入金用户数据
    # deposit_balance_first_us = f"""
    #       select  c.client_id,
    #               substr(c.occur_time,1,10) as deposit_date,
    #               c.occur_time,
    #               actual_balance  as deposit_balance
    #          from (select client_id,
    #                       money_type,
    #                       occur_time,
    #                       actual_balance,
    #                       row_number() over(partition by client_id order by occur_time asc) as rank
    #                  from  asset_jour_market
    #                 where business_type = 1
    #                   and market='P'
    #                 ) c
    #          where rank=1;
    #     """
    # 获取当天累计入金用户数据
    deposit_balance_day = f"""
        select  client_id
               ,sum(deposit_balance) as deposit_balance_day
               ,sum(sa_deposit_balance) as sa_deposit_balance_day
               ,sum(us_deposit_balance) as us_deposit_balance_day
               ,deposit_date
          from ( select  client_id,
                         trade_date as deposit_date,
                         occur_time,
                         actual_balance_us as deposit_balance,
                         if(market='SA',actual_balance,0) as sa_deposit_balance,
                         if(market='P',actual_balance,0) as us_deposit_balance
                     from asset_jour_market
                    where business_type = 1
                        and trade_date>='{start_date}' and trade_date<='{end_date}'
                            ) t
                   group by client_id,
                            deposit_date ;
        """
    # 获取首次入资用户数据,改用DENSE_RANK排序
    assets_balance_first = f'''
             select  client_id,
                              min(trade_date) as assets_in_date,
                              sum(actual_balance_us)  as assets_in_balance
                         from (select client_id,
                                      money_type,
                                      trade_date,
                                      occur_time,
                                      actual_balance_us,
                                      DENSE_RANK() over(partition by client_id order by occur_time asc) as rank
                                 from  asset_jour_market
                                where business_type in (1,3)
                                ) c
                        where rank=1 
                        group by client_id
        '''
    # 获取沙股&美股首入资用户数据,改用DENSE_RANK排序


    assets_balance_first_market = f'''
    SELECT  client_id
           ,MIN(case WHEN market = 'SA' THEN trade_date end)        AS assets_in_date_sa
           ,SUM(case WHEN market = 'SA' THEN actual_balance end)    AS assets_in_balance_sa
           ,MIN(case WHEN market = 'P' THEN trade_date end)         AS assets_in_date_us
           ,SUM(case WHEN market = 'P' THEN actual_balance end)     AS assets_in_balance_us
    FROM
    (
        SELECT  client_id
               ,market
               ,money_type
               ,trade_date
               ,occur_time
               ,actual_balance
               ,DENSE_RANK() over(PARTITION BY client_id ORDER BY  market,occur_time ASC) AS rank
        FROM asset_jour_market
        WHERE business_type IN (1, 3) 
    ) c
    WHERE rank = 1
    GROUP BY  client_id
    '''

    # # 获取美股首入资用户数据
    #
    # assets_balance_first_us = f'''
    #                     select  c.client_id,
    #                           substr(c.occur_time,1,10) as assets_in_date,
    #                           c.occur_time as assets_in_time,
    #                           actual_balance as assets_in_balance
    #                      from (select client_id,
    #                                   money_type,
    #                                   occur_time,
    #                                   actual_balance,
    #                                   row_number() over(partition by client_id order by occur_time asc) as rank
    #                              from  asset_jour_market
    #                             where business_type in (1,3) and market='P'
    #                                                               ) c
    #                     where rank=1  ;
    #     '''
    # 获取入资用户数据
    assets_balance_day = f"""
          select  client_id
                         ,sum(assets_in_balance) as assets_in_balance_day
                         ,sum(sa_actual_balance) as sa_actual_balance_day
                         ,sum(us_actual_balance) as us_actual_balance_day
                         ,assets_in_date
               from ( select  client_id,
                              trade_date as assets_in_date,
                              occur_time as assets_in_time,
                              actual_balance_us as assets_in_balance,
                              if(market='SA',actual_balance,0) as sa_actual_balance,
                              if(market='P',actual_balance,0) as us_actual_balance

                        from asset_jour_market
                                where business_type in (1,3)
                                and trade_date>='{start_date}' and trade_date<='{end_date}'
                                                         ) t
                        group by client_id,
                                 assets_in_date;       """

    # 获取当天交易数据
    trade_success_day = f"""
        SELECT  sed.client_id
               ,sed.trade_date
               ,SUM(sed.amount/IF(sed.money_type = 'USD',1,eru.rate)) AS trade_balance_day
               ,SUM(if(sed.exchange_type = 'SA',sed.amount,0)) trade_balance_day_sa
               ,SUM(if(sed.exchange_type = 'P' ,sed.amount,0)) trade_balance_day_us
               ,MAX(if(sed.exchange_type = 'SA',sed.trade_date,null)) AS trade_date_sa
               ,MAX(if(sed.exchange_type = 'P' ,sed.trade_date,null)) AS trade_date_us
        FROM
        (
            SELECT  client_id
                   ,exchange_type
                   ,money_type
                   ,trade_date
                   ,SUM(balance) AS amount
            FROM {dws}.{dws_sas_trd_client_trade_success_detail_di}
            WHERE ds >= '{start_date}'
            AND ds <= date_add('{end_date}', 15)
            AND status IN (1, 5)
            and (
            exchange_type = 'SA'
            or (exchange_type = 'P' and (security_type<>8192 or (security_type=8192 and FLAG_BIT & (2+4+8) = 0)))
            )
            GROUP BY  client_id
                     ,exchange_type
                     ,money_type
                     ,trade_date
        ) sed
        LEFT JOIN exchange_rate_usd eru
        ON eru.origin_currency = sed.money_type and eru.balance_log_date = sed.trade_date
        GROUP BY  sed.client_id
                 ,sed.trade_date
    """

    member_attribution_node = f"""
            select
             member_id
             ,node_type
             ,channel_id
             ,channel_name
            from    {dwd}.{dwd_sas_chn_member_attribution_node_df}   member_attribution_node
            left join {dim}.{dim_sa_pub_market_channel_df} market_channel on member_attribution_node.channel_id=market_channel.sell_channel
            where member_attribution_node.deleted=0
         """
    all_data = f"""
    SELECT  db.init_date                                                                                AS init_date
           ,ufd.member_id                                                                               AS member_id
           ,if(ufd.reg_date <= db.init_date,1,0)                                                        AS is_reg --是否注册 
           ,if(ufd.reg_date = db.init_date,1,0)                                                         AS is_first_reg --是否首次注册 
           ,if(ufd.open_date <= db.init_date,1,0)                                                       AS is_open --是否开户 
           ,if(ufd.open_date = db.init_date,1,0)                                                        AS is_first_open --是否首次开户 
           ,if(ufd.account_date_sa <= db.init_date,1,0)                                                 AS is_sa_open --是否沙股开户 
           ,if(ufd.account_date_sa = db.init_date,1,0)                                                  AS is_sa_first_open --当日是否沙股首次开户 
           ,if(ufd.account_date_us <= db.init_date,1,0)                                                 AS is_us_open --是否美股开户 
           ,if(ufd.account_date_us = db.init_date,1,0)                                                  AS is_us_first_open --当日是否美股首次开户 
           ,if(assets_balance_d.assets_in_balance_day <> 0 ,1,0)                                        AS is_assets --是否入资产 
           ,if(assets_balance_d.us_actual_balance_day <> 0,1,0)                                         AS is_us_assets --是否美股入资产 
           ,if(assets_balance_d.sa_actual_balance_day <> 0,1,0)                                         AS is_sa_assets --是否W沙股入资产 
           ,if(ufd.assets_in_date = db.init_date,1,0)                                                   AS is_first_assets --当日是否首次入资产 
           ,if(afm.assets_in_date_sa = db.init_date,1,0)                                                AS is_sa_first_assets --当日是否沙股首次入资产 
           ,if(afm.assets_in_date_us = db.init_date,1,0)                                                AS is_us_first_assets --当日是否美股首次入资产 
           ,assets_balance_d.assets_in_balance_day                                                      AS assets_balance --入资产金额 
           ,assets_balance_d.us_actual_balance_day                                                      AS us_assets_balance --美股入资产金额 
           ,assets_balance_d.sa_actual_balance_day                                                      AS sa_assets_balance --沙股入资产金额 
           ,if(assets_balance_f.assets_in_date = db.init_date,assets_balance_f.assets_in_balance,0)     AS first_assets_balance --当日首次入资产金额 
           ,if(afm.assets_in_date_us = db.init_date,afm.assets_in_balance_us,0)                         AS us_first_assets_balance --当日美股首次入资产金额 
           ,if(afm.assets_in_date_sa = db.init_date,afm.assets_in_balance_sa,0)                         AS sa_first_assets_balance --当日沙股首次入资产金额 
           ,if(deposit_balance_d.deposit_date <= db.init_date,1,0)                                      AS is_deposit --是否入金 
           ,if(deposit_balance_d.us_deposit_balance_day <> 0,1,0)                                       AS is_us_deposit --是否美股入金 
           ,if(deposit_balance_d.sa_deposit_balance_day <> 0,1,0)                                       AS is_sa_deposit --是否沙股入金 
           ,if(deposit_balance_f.deposit_date = db.init_date,1,0)                                       AS is_first_deposit --当日是否首次入金 
           ,if(dfm.deposit_date_sa = db.init_date,1,0)                                                  AS is_sa_first_deposit --当日是否沙股首次入金 
           ,if(dfm.deposit_date_us = db.init_date,1,0)                                                  AS is_us_first_deposit --当日是否美股首次入金 
           ,deposit_balance_d.deposit_balance_day                                                       AS deposit_balance --入金金额 
           ,deposit_balance_d.us_deposit_balance_day                                                    AS us_deposit_balance --美股入金金额 
           ,deposit_balance_d.sa_deposit_balance_day                                                    AS sa_deposit_balance --沙股入金金额 
           ,if(deposit_balance_f.deposit_date = db.init_date,deposit_balance_f.deposit_balance,0)       AS first_deposit_balance --当日首次入金金额 
           ,if(dfm.deposit_date_us = db.init_date,dfm.deposit_balance_us,0)                             AS us_first_deposit_balance --当日美股首次入金金额 
           ,if(dfm.deposit_date_sa = db.init_date,dfm.deposit_balance_sa,0)                             AS sa_first_deposit_balance --当日沙股首次入金金额 
           ,if(trans_balance_d.trans_date is not null,1,0)                                              AS is_trans --是否转股 
           ,if(trans_balance_d.us_trans_balance_day <> 0,1,0)                                           AS is_us_trans --是否美股转股 
           ,if(trans_balance_d.sa_trans_balance_day <> 0,1,0)                                           AS is_sa_trans --是否沙股转股 
           ,if(trans_balance_f.trans_date = db.init_date,1,0)                                           AS is_first_trans --当日是否首转股 
           ,if(tfm.trans_date_us = db.init_date,1,0)                                                    AS is_us_first_trans --当日是否美股首转股 
           ,if(tfm.trans_date_sa = db.init_date,1,0)                                                    AS is_sa_first_trans --当日是否沙股首转股 
           ,trans_balance_d.trans_balance_day                                                           AS trans_balance --转股金额 
           ,trans_balance_d.us_trans_balance_day                                                        AS us_trans_balance --美股转股金额 
           ,trans_balance_d.sa_trans_balance_day                                                        AS sa_trans_balance --沙股转股金额 
           ,if(trans_balance_f.trans_date = db.init_date,trans_balance_f.trans_balance,0)               AS first_trans_balance --首次转股金额 
           ,if(tfm.trans_date_us = db.init_date,tfm.trans_balance_us,0)                                 AS us_first_trans_balance --美股首次转股金额 
           ,if(tfm.trans_date_sa = db.init_date,tfm.trans_balance_sa,0)                                 AS sa_first_trans_balance --沙股首次转股金额 
           ,if(trade_success_d.trade_date is not null,1,0)                                              AS is_trade --当日是否交易 
           ,if(trade_success_d.trade_date_us is not null,1,0)                                           AS is_us_trade --当日是否美股交易 
           ,if(trade_success_d.trade_date_sa is not null,1,0)                                           AS is_sa_trade --当日是否沙股交易 
           ,if(ufd.trade_date = db.init_date,1,0)                                                       AS is_first_trade --当日是否首交易 
           ,if(ufd.first_trade_date_us = db.init_date,1,0)                                              AS is_us_first_trade --当日是否美股首交易 
           ,if(ufd.first_trade_date_sa = db.init_date,1,0)                                              AS is_sa_first_trade --当日是否沙股首交易 
           ,trade_success_d.trade_balance_day                                                           AS trade_balance --交易金额 
           ,trade_success_d.trade_balance_day_us                                                        AS us_trade_balance --美股交易金额 
           ,trade_success_d.trade_balance_day_sa                                                        AS sa_trade_balance --沙股交易金额 
           ,if(ufd.trade_date = db.init_date,ufd.trade_balance/coalesce(eru.rate,1),0)                  AS first_trade_balance -- 首交易金额, USD 
           ,if(ufd.first_trade_date_us = db.init_date,ufd.first_trade_amount_us/coalesce(eru.rate,1),0) AS us_first_trade_balance -- 美股首交易金额, USD 
           ,if(ufd.first_trade_date_sa = db.init_date,ufd.first_trade_amount_sa,0)                      AS sa_first_trade_balance -- 沙股首交易金额, SAR 
           ,account_base.pi_flag                                                                        AS is_pi --专业投资者 
           ,'system'                                                                                    AS created_by
           ,'system'                                                                                    AS updated_by
           ,current_timestamp()                                                                         AS created_time
           ,current_timestamp()                                                                         AS updated_time
           ,db.init_date                                                                                AS ds
    FROM date_tb db
    JOIN {dws}.{dws_sas_pub_user_first_data_df} ufd ON 1=1
    left join (select balance_log_date,rate from exchange_rate_usd where origin_currency='SAR') eru on eru.balance_log_date=db.init_date
    
    LEFT JOIN assets_balance_day assets_balance_d ON ufd.client_id=assets_balance_d.client_id and db.init_date=assets_balance_d.assets_in_date
    LEFT JOIN assets_balance_first assets_balance_f ON ufd.client_id=assets_balance_f.client_id 
    LEFT JOIN assets_balance_first_market afm ON ufd.client_id=afm.client_id 

    
    LEFT JOIN deposit_balance_day deposit_balance_d ON ufd.client_id=deposit_balance_d.client_id and db.init_date=deposit_balance_d.deposit_date
    LEFT JOIN deposit_balance_first deposit_balance_f ON ufd.client_id=deposit_balance_f.client_id
    LEFT JOIN deposit_balance_first_market dfm ON ufd.client_id=dfm.client_id

    
    LEFT JOIN trans_balance_day trans_balance_d ON ufd.client_id=trans_balance_d.client_id and db.init_date=trans_balance_d.trans_date
    LEFT JOIN trans_balance_first trans_balance_f ON ufd.client_id=trans_balance_f.client_id
    LEFT JOIN trans_balance_first_market tfm ON ufd.client_id=tfm.client_id
    
    LEFT JOIN trade_success_day trade_success_d ON ufd.client_id=trade_success_d.client_id and db.init_date=trade_success_d.trade_date
    LEFT JOIN (select ds,client_id,max(pi_flag) as pi_flag from {dws}.{dws_sas_pty_account_base_info_di} where ds>='{start_date}' and ds<='{end_date}' group by ds,client_id) account_base on db.init_date=account_base.ds and ufd.client_id=account_base.client_id
    """
    inser_sql = f"""
    INSERT OVERWRITE TABLE {ads}.{target_table} PARTITION(ds)
    SELECT init_date
         ,member_id
         ,is_reg                    --是否注册
         ,is_first_reg              --是否首次注册
         ,is_open                   --是否开户
         ,is_first_open             --是否首次开户
         ,is_sa_open                --是否沙股开户
         ,is_sa_first_open          --当日是否沙股首次开户
         ,is_us_open                --是否美股开户
         ,is_us_first_open          --当日是否美股首次开户
         ,is_assets                 --是否入资产
         ,is_us_assets              --是否美股入资产
         ,is_sa_assets              --是否沙股入资产
        ,is_first_assets            --当日是否首次入资产
        ,is_sa_first_assets         --当日是否沙股首次入资产
        ,is_us_first_assets         --当日是否美股首次入资产
        ,assets_balance             --入资产金额
        ,us_assets_balance          --美股入资产金额
        ,sa_assets_balance          --沙股入资产金额
        ,first_assets_balance       --当日首次入资产金额
        ,us_first_assets_balance    --当日美股首次入资产金额
        ,sa_first_assets_balance    --当日沙股首次入资产金额
        ,is_deposit                 --是否入金
        ,is_us_deposit              --是否美股入金
        ,is_sa_deposit              --是否沙股入金
        ,is_first_deposit           --当日是否首次入金
        ,is_sa_first_deposit        --当日是否沙股首次入金
        ,is_us_first_deposit        --当日是否美股首次入金
        ,deposit_balance            --入金金额
        ,us_deposit_balance         --美股入金金额
        ,sa_deposit_balance         --沙股入金金额
        ,first_deposit_balance      --当日首次入金金额
        ,us_first_deposit_balance   --当日美股首次入金金额
        ,sa_first_deposit_balance   --当日沙股首次入金金额
        ,is_trans                   --是否转股
        ,is_us_trans                --是否美股转股
        ,is_sa_trans                --是否沙股转股
        ,is_first_trans             --当日是否首转股
        ,is_us_first_trans          --当日是否美股首转股
        ,is_sa_first_trans          --当日是否沙股首转股
        ,trans_balance              --转股金额
        ,us_trans_balance           --美股转股金额
        ,sa_trans_balance           --沙股转股金额
        ,first_trans_balance        --首次转股金额
        ,us_first_trans_balance     --美股首次转股金额
        ,sa_first_trans_balance     --沙股首次转股金额
            
        ,is_trade                   --当日是否交易
        ,is_us_trade                --当日是否美股交易
        ,is_sa_trade                --当日是否沙股交易
            
        ,is_first_trade             --当日是否首交易
        ,is_us_first_trade          --当日是否美股首交易
        ,is_sa_first_trade          --当日是否沙股首交易
            
        ,trade_balance              --交易金额
        ,us_trade_balance           --美股交易金额
        ,sa_trade_balance           --沙股交易金额
            
        ,first_trade_balance        -- 首交易金额,USD
        ,us_first_trade_balance     -- 美股首交易金额,USD
        ,sa_first_trade_balance     -- 沙股首交易金额,SAR
        ,is_pi                      --专业投资者
        ,created_by
        ,updated_by
        ,created_time
        ,updated_time
        ,ds
    FROM all_data
    where is_first_reg+is_sa_first_open+is_us_first_open+is_assets+is_trade>0
    """

    spark.sql(exchange_rate_sar).createOrReplaceTempView("exchange_rate_sar")
    spark.sql(exchange_rate_usd).createOrReplaceTempView("exchange_rate_usd")
    spark.sql(asset_jour_market).createOrReplaceTempView("asset_jour_market")
    spark.sql(assets_balance_first).createOrReplaceTempView("assets_balance_first")
    spark.sql(assets_balance_day).createOrReplaceTempView("assets_balance_day")

    spark.sql(assets_balance_first_market).createOrReplaceTempView("assets_balance_first_market")
    # spark.sql(assets_balance_first_us).createOrReplaceTempView("assets_balance_first_us")
    spark.sql(deposit_balance_day).createOrReplaceTempView("deposit_balance_day")
    spark.sql(deposit_balance_first).createOrReplaceTempView("deposit_balance_first")
    spark.sql(deposit_balance_first_market).createOrReplaceTempView("deposit_balance_first_market")
    # spark.sql(deposit_balance_first_us).createOrReplaceTempView("deposit_balance_first_us")
    spark.sql(trans_balance_day).createOrReplaceTempView("trans_balance_day")
    spark.sql(trans_balance_first).createOrReplaceTempView("trans_balance_first")
    spark.sql(trans_balance_first_market).createOrReplaceTempView("trans_balance_first_market")
    # spark.sql(trans_balance_first_us).createOrReplaceTempView("trans_balance_first_us")
    spark.sql(trade_success_day).createOrReplaceTempView("trade_success_day")
    # spark.sql(trade_success_first).createOrReplaceTempView("trade_success_first")
    # spark.sql(trade_success_first_sa).createOrReplaceTempView("trade_success_first_sa")
    # spark.sql(trade_success_first_us).createOrReplaceTempView("trade_success_first_us")
    spark.sql(member_attribution_node).createOrReplaceTempView("member_attribution_node")

    spark.sql(all_data).createOrReplaceTempView("all_data")
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql(inser_sql)


main()








