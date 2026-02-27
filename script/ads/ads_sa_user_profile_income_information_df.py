#!/usr/bin/python
# -*- coding: utf-8 -*-
# **************************************************************************************************
# Program Name          : ads_sa_user_profile_income_information_df.py
# Program Version       : V1.00
# Function Description  : ads_user_profile
# Business Description  : sahm 用户标签-收入信息
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2024-06-19
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime


def main():
    ####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_user_profile_income_information_df").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'

    t_target = 'ads_sa_user_profile_income_information_df'

    dws_sas_pty_user_info_df = 'dws_sas_pty_user_info_df'

    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'

    dws_sas_trd_client_fund_jour_di = 'dws_sas_trd_client_fund_jour_di'

    dws_sas_ast_client_penalty_inf_di = 'dws_sas_ast_client_penalty_inf_di'

    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'

    income_sql = f"""
    with  t_rate as   (
        SELECT  balance_log_date
            ,origin_currency
            ,cast(MAX(if(calculate_method = 1,1/rate,rate)) as decimal(32,9)) AS rate
        FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
        WHERE exchange_rate_type = 2
     --   AND origin_money_type = 4
        AND dest_money_type = 32
        GROUP BY  balance_log_date,origin_currency
    ) 
    select 
         a.member_id
        ,a.client_id
        ,COALESCE(t.total_trading_income, 0)+COALESCE(t1.penalty, 0)+COALESCE(t1.short_penalty, 0)+COALESCE(t2.total_financing_income_us, 0)+COALESCE(t2.total_securities_lending_income_us, 0) AS total_income_amount
        ,COALESCE(t.total_trading_income_sa, 0)+COALESCE(t1.penalty, 0)+COALESCE(t1.short_penalty, 0) AS total_income_amount_sa
        ,COALESCE(t.total_trading_income_us, 0)+COALESCE(t2.total_financing_income_us, 0)+COALESCE(t2.total_securities_lending_income_us, 0) AS total_income_amount_us
        ,COALESCE(t.total_trading_income, 0) AS total_trading_income
        ,COALESCE(t.total_trading_income_sa, 0) AS total_trading_income_sa
        ,COALESCE(t.total_trading_income_us, 0) AS total_trading_income_us
        ,COALESCE(t.total_trading_income_sa_stock, 0) AS total_trading_income_sa_stock
        ,COALESCE(t.total_trading_income_sa_etfs, 0) AS total_trading_income_sa_etfs
        ,COALESCE(t.total_trading_income_sa_reits, 0) AS total_trading_income_sa_reits
        ,COALESCE(t.total_trading_income_sa_cefs, 0) AS total_trading_income_sa_cefs
        ,COALESCE(t.total_trading_income_sa_warrants, 0) AS total_trading_income_sa_warrants
        ,COALESCE(t.total_trading_income_us_stock, 0) AS total_trading_income_us_stock
        ,COALESCE(t.total_trading_income_us_etfs, 0) AS total_trading_income_us_etfs
        ,COALESCE(t.total_trading_income_us_otc, 0) AS total_trading_income_us_otc
        ,COALESCE(t.total_trading_income_us_turbo, 0) AS total_trading_income_us_turbo
        ,COALESCE(t.total_commission_income, 0) AS total_commission_income
        ,COALESCE(t.total_commission_income_sa, 0) AS total_commission_income_sa
        ,COALESCE(t.total_commission_income_us, 0) AS total_commission_income_us
        ,COALESCE(t.total_commission_income_sa_stock, 0) AS total_commission_income_sa_stock
        ,COALESCE(t.total_commission_income_sa_etfs, 0) AS total_commission_income_sa_etfs
        ,COALESCE(t.total_commission_income_sa_reits, 0) AS total_commission_income_sa_reits
        ,COALESCE(t.total_commission_income_sa_cefs, 0) AS total_commission_income_sa_cefs
        ,COALESCE(t.total_commission_income_sa_warrants, 0) AS total_commission_income_sa_warrants
        ,COALESCE(t.total_commission_income_us_stock, 0) AS total_commission_income_us_stock
        ,COALESCE(t.total_commission_income_us_etfs, 0) AS total_commission_income_us_etfs
        ,COALESCE(t.total_commission_income_us_otc, 0) AS total_commission_income_us_otc
        ,COALESCE(t.total_commission_income_us_warrants, 0) AS total_commission_income_us_warrants
        ,COALESCE(t.total_trading_income_us_option, 0) AS total_trading_income_us_option
        ,COALESCE(t.total_commission_income_us_option, 0) AS total_commission_income_us_option
        ,COALESCE(t1.penalty, 0)+COALESCE(t1.short_penalty, 0)+COALESCE(t2.total_financing_income_us, 0)+COALESCE(t2.total_securities_lending_income_us, 0) AS total_non_trading_income
        ,COALESCE(t1.penalty, 0)+COALESCE(t1.short_penalty, 0) AS total_non_trading_income_sa
        ,COALESCE(t2.total_financing_income_us, 0)+COALESCE(t2.total_securities_lending_income_us, 0) AS total_non_trading_income_us
        ,COALESCE(t1.penalty, 0) AS total_free_margin_income_sa
        ,COALESCE(t1.short_penalty, 0) AS total_murabaha_income_sa
        ,COALESCE(t2.total_financing_income_us, 0) AS total_financing_income_us
        ,COALESCE(t2.total_securities_lending_income_us, 0) AS total_securities_lending_income_us
    FROM  {dws}.{dws_sas_pty_user_info_df} a
    LEFT JOIN 
    (
        SELECT
            client_id
            ,sum(IF(money_type='SAR',abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate )) as total_trading_income
            ,sum(case when exchange_type='SA' then IF(money_type='SAR',abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate) end) as total_trading_income_sa
            ,sum(case when exchange_type='P' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate )end) as total_trading_income_us
            ,sum(case when exchange_type='SA' and stock_type='STOCK' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_sa_stock
            ,sum(case when exchange_type='SA' and stock_type='ETF' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_sa_etfs
            ,sum(case when exchange_type='SA' and stock_type='REIT' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_sa_reits
            ,sum(case when exchange_type='SA' and stock_type='CEF' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_sa_cefs
            ,sum(case when exchange_type='SA' and stock_type='RIGHT' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_sa_warrants
            ,sum(case when exchange_type='P' and stock_type='STOCK' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_us_stock
            ,sum(case when exchange_type='P' and stock_type='ETF' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_us_etfs
            ,sum(case when exchange_type='P' and stock_plate = 32 then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_us_otc
            ,sum(case when exchange_type='P' and stock_type='WRNT' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate ) end) as total_trading_income_us_turbo
            ,sum( IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) ) as total_commission_income
            ,sum(case when exchange_type='SA' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_sa
            ,sum(case when exchange_type='P' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_us
            ,sum(case when exchange_type='SA' and stock_type='STOCK' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_sa_stock
            ,sum(case when exchange_type='SA' and stock_type='ETF' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_sa_etfs
            ,sum(case when exchange_type='SA' and stock_type='REIT' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_sa_reits
            ,sum(case when exchange_type='SA' and stock_type='CEF' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_sa_cefs
            ,sum(case when exchange_type='SA' and stock_type='RIGHT' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_sa_warrants
            ,sum(case when exchange_type='P' and stock_type='STOCK' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_us_stock
            ,sum(case when exchange_type='P' and stock_type='ETF' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_us_etfs
            ,sum(case when exchange_type='P' and stock_plate = 32 then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_us_otc
            ,sum(case when exchange_type='P' and stock_type='WRNT' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as total_commission_income_us_warrants
            ,sum(case when stock_type='OPTION' then IF(money_type = 'SAR' ,fare0,fare0*t_rate.rate) end) as  total_commission_income_us_option
            ,sum(case when stock_type='OPTION' then IF(money_type = 'SAR' ,abs(clear_balance-balance),abs(clear_balance-balance)*t_rate.rate) end) as total_trading_income_us_option
        FROM {dws}.{dws_sas_trd_client_trade_success_detail_di} t 
        left join t_rate on  t.ds=t_rate.balance_log_date AND t.money_type=t_rate.origin_currency
        WHERE t.status in (1,5)
        GROUP BY t.client_id
    ) t 
    ON a.client_id=t.client_id
    LEFT JOIN 
    (
        select 
            client_id,
            sum(case when transfer_biz_type in (514,515) then  IF(money_type='SAR',abs(occur_balance),abs(occur_balance)*t_rate.rate) else 0 end) as penalty,  -- 沙股融资Free Margin收入 
            sum(case when transfer_biz_type in (510,511,512,513) then  IF(money_type='SAR',abs(occur_balance),abs(occur_balance)*t_rate.rate) else 0 end) as short_penalty  --  沙股融资Murabaha收入
        from {dws}.{dws_sas_trd_client_fund_jour_di} t 
        left join t_rate on  t.ds=t_rate.balance_log_date AND t.money_type=t_rate.origin_currency
        where t.transfer_biz_type  in (510,511,512,513, 514,515)
        group by t.client_id
    ) t1
    on a.client_id=t1.client_id
    LEFT JOIN  
    (
        SELECT
            client_id
            ,sum(IF(money_type='SAR',(auto_penalty+adjust_penalty),(auto_penalty+adjust_penalty)*t_rate.rate))                          as total_financing_income_us
            ,sum(IF(money_type='SAR',(auto_short_penalty+adjust_short_penalty),(auto_short_penalty+adjust_short_penalty)*t_rate.rate))  as total_securities_lending_income_us
        FROM {dws}.{dws_sas_ast_client_penalty_inf_di} t
        left join t_rate on  t.ds=t_rate.balance_log_date AND t.money_type=t_rate.origin_currency
        group by t.client_id
    ) t2
    on a.client_id=t2.client_id
    """

    insert_sql = f"""
    insert overwrite table {ads}.{t_target}
    SELECT
         member_id
        ,client_id
        ,total_income_amount
        ,total_income_amount_sa
        ,total_income_amount_us
        ,total_trading_income
        ,total_trading_income_sa
        ,total_trading_income_us
        ,total_trading_income_sa_stock
        ,total_trading_income_sa_etfs
        ,total_trading_income_sa_reits
        ,total_trading_income_sa_cefs
        ,total_trading_income_sa_warrants
        ,total_trading_income_us_stock
        ,total_trading_income_us_etfs
        ,total_trading_income_us_otc
        ,total_trading_income_us_turbo
        ,total_commission_income
        ,total_commission_income_sa
        ,total_commission_income_us
        ,total_commission_income_sa_stock
        ,total_commission_income_sa_etfs
        ,total_commission_income_sa_reits
        ,total_commission_income_sa_cefs
        ,total_commission_income_sa_warrants
        ,total_commission_income_us_stock
        ,total_commission_income_us_etfs
        ,total_commission_income_us_otc
        ,total_commission_income_us_warrants
        ,total_trading_income_us_option
        ,total_commission_income_us_option
        ,total_non_trading_income
        ,total_non_trading_income_sa
        ,total_non_trading_income_us
        ,total_free_margin_income_sa
        ,total_murabaha_income_sa
        ,total_financing_income_us
        ,total_securities_lending_income_us
        ,'system'   as created_by
        ,'system'   as updated_by
        ,now()      as created_time
        ,now()      as updated_time
    FROM income_table
    """
    ####=========================================================================Code======================================================================================================####
    spark.sql(income_sql).createOrReplaceTempView("income_table")
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    # 插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
