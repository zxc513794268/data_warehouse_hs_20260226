#!/usr/bin/python
# -*- coding: utf-8 -*-
#**************************************************************************************************
# Program Name          : ads_sa_user_profile_transaction_information_df.py
# Program Version       : V1.00
# Function Description  : ads_user_profile
# Business Description  : sahm 用户标签-交易信息
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Byron.wu
# Create Date           : 2024-05-27
# Data Source           :
# LOG                   :
# **************************************************************************************************

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys
import datetime

def main():
    ####===================================================================Environment========================================================================================####
    spark = SparkSession.builder.appName("ads_sa_user_profile_transaction_information_df").enableHiveSupport().getOrCreate()
    ####===================================================================Parameter==========================================================================================####
    dws = 'sahm_dws'
    ads = 'sahm_ads'
    dim = 'sahm_dim'
    t_target = 'ads_sa_user_profile_transaction_information_df'
    #用户交易数据
    dws_sas_trd_client_trade_success_detail_di = 'dws_sas_trd_client_trade_success_detail_di'

    #汇率表
    dim_sa_pub_settle_exchange_rate_df = 'dim_sa_pub_settle_exchange_rate_df'
    execution_date = sys.argv[1]
    # 截止上月交易笔数
    tmp_until_last_month_trade_times=f"""
      select member_id
         , client_id
         , coalesce(trade_cnt / month_cnt,0)    as montly_trade_count    -- 截止上月月均交易笔数
         , coalesce(trade_cnt_us / month_cnt_us,0) as montly_trade_count_us -- 截止上月月均交易笔数-美股
         , coalesce(trade_cnt_sa / month_cnt_sa,0) as montly_trade_count_sa -- 截止上月月均交易笔数-沙股
         , month_cnt
         , month_cnt_us
         , month_cnt_sa
         , trade_cnt
         , trade_cnt_us
         , trade_cnt_sa
    from (select member_id
               , client_id
               , count(distinct substr(trade_date, 1, 7)) as month_cnt
               , count(*)                                 as trade_cnt
               , count(if(exchange_type = 'P', 1, null))  AS trade_cnt_us
               , count(distinct if(exchange_type = 'P', substr(trade_date, 1, 7), null))  AS month_cnt_us
               , count(if(exchange_type = 'SA', 1, null)) AS trade_cnt_sa
               , count(distinct if(exchange_type = 'SA', substr(trade_date, 1, 7), null)) AS month_cnt_sa
          from sahm_dws.dws_sas_trd_client_trade_success_detail_di
          where trade_date < concat(substr('{execution_date}', 1, 7), '-01')
            AND status in (1, 5)
            --     8192表示期权，FLAG_BIT & (2 + 4 + 8) = 0中的 2：期权行权 4：期权指派 8：期权过期
            AND (security_type <> 8192 OR (security_type = 8192 AND FLAG_BIT & (2 + 4 + 8) = 0))
          group by member_id, client_id) t1;
    """
    tmp_acc=f"""
    SELECT
          member_id                                                                                                                                    AS member_id
         ,client_id                                                                                                                                    AS client_id
    -- 交易合计:汇总
         ,coalesce(SUM(case WHEN entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                      AS total_buy_amount
         ,coalesce(SUM(case WHEN entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                      AS total_sell_amount
         ,coalesce(SUM(IF(money_type = 'SAR',balance,balance*t_rate.rate)) ,0)                                                             AS total_trade_amount
         ,coalesce(SUM(case WHEN entrust_bs IN (1,3) THEN entrust_cnt end),0)                                                                          AS total_buy_count
         ,coalesce(SUM(case WHEN entrust_bs IN (2,4) THEN entrust_cnt end),0)                                                                          AS total_sell_count
         ,coalesce(SUM(entrust_cnt) ,0)                                                                                                                AS total_trade_count
         ,coalesce(SUM(case WHEN entrust_bs IN (1,3) AND stock_type <> 'OPTION' then total_quantity end) ,0)                                             AS total_buy_quantity
         ,coalesce(SUM(case WHEN entrust_bs IN (2,4) AND stock_type <> 'OPTION' then total_quantity end) ,0)                                             AS total_sell_quantity
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' then total_quantity end ) ,0)                                                                    AS total_trade_quantity
    -- 交易合计:美股
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_us
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_us
         ,coalesce(SUM(case WHEN exchange_type = 'P' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                      AS total_trade_amount_us
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                                                 AS total_buy_count_us
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                                                 AS total_sell_count_us
         ,coalesce(SUM(case WHEN exchange_type = 'P' THEN entrust_cnt end) ,0)                                                                         AS total_trade_count_us
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) then total_quantity end) ,0)                     AS total_buy_quantity_us
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) then total_quantity end) ,0)                     AS total_sell_quantity_us
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' then total_quantity end) ,0)                                             AS total_trade_quantity_us
    -- 交易合计:沙股
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_sa
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_sa
         ,coalesce(SUM(case WHEN exchange_type = 'SA' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                     AS total_trade_amount_sa
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                                                AS total_buy_count_sa
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                                                AS total_sell_count_sa
         ,coalesce(SUM(case WHEN exchange_type = 'SA' THEN entrust_cnt end) ,0)                                                                        AS total_trade_count_sa
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) then total_quantity end) ,0)                    AS total_buy_quantity_sa
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) then total_quantity end) ,0)                    AS total_sell_quantity_sa
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' then total_quantity end) ,0)                                            AS total_trade_quantity_sa
    -- 期权
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' AND entrust_bs IN (1,3) then total_quantity end),0)                                               AS total_option_buy_volume
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' AND entrust_bs IN (2,4) then total_quantity end) ,0)                                              AS total_option_sell_volume
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' then total_quantity end) ,0)                                                                      AS total_option_trade_volume
    -- 股票合计:汇总
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_stock_all
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_stock_all
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                   AS total_trade_amount_stock_all
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN entrust_cnt end),0)                                               AS total_buy_count_stock_all
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN entrust_cnt end),0)                                               AS total_sell_count_stock_all
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' THEN entrust_cnt end) ,0)                                                                      AS total_trade_count_stock_all
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (1,3) then total_quantity end) ,0)                                             AS total_buy_quantity_stock_all
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (2,4) then total_quantity end) ,0)                                             AS total_sell_quantity_stock_all
         ,coalesce(SUM(case WHEN stock_type <> 'OPTION' then total_quantity end) ,0)                                                                     AS total_trade_quantity_stock_all
    -- 股票合计:美股
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_us_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_us_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_us_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN entrust_cnt end),0)                       AS total_buy_count_us_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN entrust_cnt end),0)                       AS total_sell_count_us_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' THEN entrust_cnt end) ,0)                                              AS total_trade_count_us_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) then total_quantity end) ,0)                     AS total_buy_quantity_us_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) then total_quantity end) ,0)                     AS total_sell_quantity_us_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' then total_quantity end) ,0)                                             AS total_trade_quantity_us_stock_all
    -- 股票合计:沙股
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_sa_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_sa_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_sa_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN entrust_cnt end),0)                      AS total_buy_count_sa_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN entrust_cnt end),0)                      AS total_sell_count_sa_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' THEN entrust_cnt end) ,0)                                             AS total_trade_count_sa_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) then total_quantity end) ,0)                    AS total_buy_quantity_sa_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) then total_quantity end) ,0)                    AS total_sell_quantity_sa_stock_all
         ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' then total_quantity end) ,0)                                            AS total_trade_quantity_sa_stock_all
    -- 正股:汇总
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                     AS total_trade_amount_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                                                AS total_buy_count_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                                                AS total_sell_count_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' THEN entrust_cnt end) ,0)                                                                        AS total_trade_count_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (1,3) then total_quantity end) ,0)                                               AS total_buy_quantity_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (2,4) then total_quantity end) ,0)                                               AS total_sell_quantity_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' then total_quantity end) ,0)                                                                       AS total_trade_quantity_stock
    -- 正股:美股正股
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_us_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_us_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_us_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                        AS total_buy_count_us_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                        AS total_sell_count_us_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' THEN entrust_cnt end) ,0)                                                AS total_trade_count_us_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (1,3) then total_quantity end) ,0)                       AS total_buy_quantity_us_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (2,4) then total_quantity end) ,0)                       AS total_sell_quantity_us_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' then total_quantity end) ,0)                                               AS total_trade_quantity_us_stock
    -- 正股:沙股正股
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_sa_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_sa_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_sa_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                       AS total_buy_count_sa_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                       AS total_sell_count_sa_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' THEN entrust_cnt end) ,0)                                               AS total_trade_count_sa_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (1,3) then total_quantity end) ,0)                      AS total_buy_quantity_sa_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (2,4) then total_quantity end) ,0)                      AS total_sell_quantity_sa_stock
         ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' then total_quantity end) ,0)                                              AS total_trade_quantity_sa_stock
    -- 美股-etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_us_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_us_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_us_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                          AS total_buy_count_us_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                          AS total_sell_count_us_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' THEN entrust_cnt end) ,0)                                                  AS total_trade_count_us_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (1,3) then total_quantity end) ,0)                         AS total_buy_quantity_us_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (2,4) then total_quantity end) ,0)                         AS total_sell_quantity_us_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' then total_quantity end) ,0)                                                 AS total_trade_quantity_us_etfs
    -- 美股-otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_us_otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_us_otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_us_otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                            AS total_buy_count_us_otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                            AS total_sell_count_us_otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 THEN entrust_cnt end) ,0)                                                    AS total_trade_count_us_otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (1,3) then total_quantity end) ,0)                           AS total_buy_quantity_us_otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (2,4) then total_quantity end) ,0)                           AS total_sell_quantity_us_otc
         ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 then total_quantity end) ,0)                                                   AS total_trade_quantity_us_otc
    -- 美股-涡轮
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_us_turbo
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_us_turbo
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_us_turbo
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                         AS total_buy_count_us_turbo
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                         AS total_sell_count_us_turbo
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' THEN entrust_cnt end) ,0)                                                 AS total_trade_count_us_turbo
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (1,3) then total_quantity end) ,0)                        AS total_buy_quantity_us_turbo
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (2,4) then total_quantity end) ,0)                        AS total_sell_quantity_us_turbo
         ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' then total_quantity end) ,0)                                                AS total_trade_quantity_us_turbo
    -- 沙股-etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_sa_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_sa_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_sa_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                         AS total_buy_count_sa_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                         AS total_sell_count_sa_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' THEN entrust_cnt end) ,0)                                                 AS total_trade_count_sa_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) then total_quantity end) ,0)                        AS total_buy_quantity_sa_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) then total_quantity end) ,0)                        AS total_sell_quantity_sa_etfs
         ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' then total_quantity end) ,0)                                                AS total_trade_quantity_sa_etfs
    -- 沙股-reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_sa_reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_sa_reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_sa_reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                        AS total_buy_count_sa_reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                        AS total_sell_count_sa_reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' THEN entrust_cnt end) ,0)                                                AS total_trade_count_sa_reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) then total_quantity end) ,0)                       AS total_buy_quantity_sa_reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) then total_quantity end) ,0)                       AS total_sell_quantity_sa_reits
         ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' then total_quantity end) ,0)                                               AS total_trade_quantity_sa_reits
    -- 沙股-cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_sa_cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_sa_cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_sa_cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                         AS total_buy_count_sa_cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                         AS total_sell_count_sa_cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' THEN entrust_cnt end) ,0)                                                 AS total_trade_count_sa_cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) then total_quantity end) ,0)                        AS total_buy_quantity_sa_cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) then total_quantity end) ,0)                        AS total_sell_quantity_sa_cefs
         ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' then total_quantity end) ,0)                                                AS total_trade_quantity_sa_cefs
    -- 沙股-权证
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_buy_amount_sa_warrant
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_sell_amount_sa_warrant
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' THEN IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0) AS total_trade_amount_sa_warrant
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                       AS total_buy_count_sa_warrant
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                       AS total_sell_count_sa_warrant
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' THEN entrust_cnt end) ,0)                                               AS total_trade_count_sa_warrant
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) then total_quantity end) ,0)                      AS total_buy_quantity_sa_warrant
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) then total_quantity end) ,0)                      AS total_sell_quantity_sa_warrant
         ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' then total_quantity end) ,0)                                              AS total_trade_quantity_sa_warrant
    -- 期权
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' AND entrust_bs IN (1,3) THEN entrust_cnt end) ,0)                       AS total_buy_count_option
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' AND entrust_bs IN (2,4) THEN entrust_cnt end) ,0)                       AS total_sell_count_option
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' THEN entrust_cnt end) ,0)                                               AS total_trade_count_option
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' AND entrust_bs IN (1,3) then IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                      AS total_buy_amount_option
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' AND entrust_bs IN (2,4) then IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                      AS total_sell_amount_option
         ,coalesce(SUM(case WHEN stock_type = 'OPTION' then IF(money_type = 'SAR',balance,balance*t_rate.rate) end) ,0)                                              AS total_trade_amount_option
         ,'system'                                                                                                                                     AS created_by
         ,'system'                                                                                                                                     AS updated_by
         ,now()                                                                                                                                        AS created_time
         ,now()                                                                                                                                        AS updated_time
    FROM {dws}.{dws_sas_trd_client_trade_success_detail_di} t
    left join
    (
        SELECT  balance_log_date
                ,origin_currency
                ,cast(MAX(if(calculate_method = 1,1/rate,rate)) as decimal(32,9)) AS rate
        FROM {dim}.{dim_sa_pub_settle_exchange_rate_df}
        WHERE exchange_rate_type = 2
        -- AND origin_money_type = 4
        AND dest_money_type = 32
        GROUP BY  balance_log_date,origin_currency
    ) t_rate
    on t.ds=t_rate.balance_log_date and t.money_type=t_rate.origin_currency
    where status in (1,5)
    and 
    (
        security_type<>8192
        or (
            security_type=8192 
            and FLAG_BIT & (2+4+8) = 0
        ) 
    )
    GROUP BY member_id,client_id
    """
    spark.sql(tmp_until_last_month_trade_times).createOrReplaceTempView('tmp_until_last_month_trade_times')
    spark.sql(tmp_acc).createOrReplaceTempView('tmp_acc')
    insert_sql = f"""
    insert overwrite table {ads}.{t_target}
    select t1.member_id
     , t1.client_id
     , t1.total_buy_amount
     , t1.total_sell_amount
     , t1.total_trade_amount
     , t1.total_buy_count
     , t1.total_sell_count
     , t1.total_trade_count
     , t1.total_buy_quantity
     , t1.total_sell_quantity
     , t1.total_trade_quantity
     , t1.total_buy_amount_us
     , t1.total_sell_amount_us
     , t1.total_trade_amount_us
     , t1.total_buy_count_us
     , t1.total_sell_count_us
     , t1.total_trade_count_us
     , t1.total_buy_quantity_us
     , t1.total_sell_quantity_us
     , t1.total_trade_quantity_us
     , t1.total_buy_amount_sa
     , t1.total_sell_amount_sa
     , t1.total_trade_amount_sa
     , t1.total_buy_count_sa
     , t1.total_sell_count_sa
     , t1.total_trade_count_sa
     , t1.total_buy_quantity_sa
     , t1.total_sell_quantity_sa
     , t1.total_trade_quantity_sa
     , t1.total_option_buy_volume
     , t1.total_option_sell_volume
     , t1.total_option_trade_volume
     , t1.total_buy_amount_stock_all
     , t1.total_sell_amount_stock_all
     , t1.total_trade_amount_stock_all
     , t1.total_buy_count_stock_all
     , t1.total_sell_count_stock_all
     , t1.total_trade_count_stock_all
     , t1.total_buy_quantity_stock_all
     , t1.total_sell_quantity_stock_all
     , t1.total_trade_quantity_stock_all
     , t1.total_buy_amount_us_stock_all
     , t1.total_sell_amount_us_stock_all
     , t1.total_trade_amount_us_stock_all
     , t1.total_buy_count_us_stock_all
     , t1.total_sell_count_us_stock_all
     , t1.total_trade_count_us_stock_all
     , t1.total_buy_quantity_us_stock_all
     , t1.total_sell_quantity_us_stock_all
     , t1.total_trade_quantity_us_stock_all
     , t1.total_buy_amount_sa_stock_all
     , t1.total_sell_amount_sa_stock_all
     , t1.total_trade_amount_sa_stock_all
     , t1.total_buy_count_sa_stock_all
     , t1.total_sell_count_sa_stock_all
     , t1.total_trade_count_sa_stock_all
     , t1.total_buy_quantity_sa_stock_all
     , t1.total_sell_quantity_sa_stock_all
     , t1.total_trade_quantity_sa_stock_all
     , t1.total_buy_amount_stock
     , t1.total_sell_amount_stock
     , t1.total_trade_amount_stock
     , t1.total_buy_count_stock
     , t1.total_sell_count_stock
     , t1.total_trade_count_stock
     , t1.total_buy_quantity_stock
     , t1.total_sell_quantity_stock
     , t1.total_trade_quantity_stock
     , t1.total_buy_amount_us_stock
     , t1.total_sell_amount_us_stock
     , t1.total_trade_amount_us_stock
     , t1.total_buy_count_us_stock
     , t1.total_sell_count_us_stock
     , t1.total_trade_count_us_stock
     , t1.total_buy_quantity_us_stock
     , t1.total_sell_quantity_us_stock
     , t1.total_trade_quantity_us_stock
     , t1.total_buy_amount_sa_stock
     , t1.total_sell_amount_sa_stock
     , t1.total_trade_amount_sa_stock
     , t1.total_buy_count_sa_stock
     , t1.total_sell_count_sa_stock
     , t1.total_trade_count_sa_stock
     , t1.total_buy_quantity_sa_stock
     , t1.total_sell_quantity_sa_stock
     , t1.total_trade_quantity_sa_stock
     , t1.total_buy_amount_us_etfs
     , t1.total_sell_amount_us_etfs
     , t1.total_trade_amount_us_etfs
     , t1.total_buy_count_us_etfs
     , t1.total_sell_count_us_etfs
     , t1.total_trade_count_us_etfs
     , t1.total_buy_quantity_us_etfs
     , t1.total_sell_quantity_us_etfs
     , t1.total_trade_quantity_us_etfs
     , t1.total_buy_amount_us_otc
     , t1.total_sell_amount_us_otc
     , t1.total_trade_amount_us_otc
     , t1.total_buy_count_us_otc
     , t1.total_sell_count_us_otc
     , t1.total_trade_count_us_otc
     , t1.total_buy_quantity_us_otc
     , t1.total_sell_quantity_us_otc
     , t1.total_trade_quantity_us_otc
     , t1.total_buy_amount_us_turbo
     , t1.total_sell_amount_us_turbo
     , t1.total_trade_amount_us_turbo
     , t1.total_buy_count_us_turbo
     , t1.total_sell_count_us_turbo
     , t1.total_trade_count_us_turbo
     , t1.total_buy_quantity_us_turbo
     , t1.total_sell_quantity_us_turbo
     , t1.total_trade_quantity_us_turbo
     , t1.total_buy_amount_sa_etfs
     , t1.total_sell_amount_sa_etfs
     , t1.total_trade_amount_sa_etfs
     , t1.total_buy_count_sa_etfs
     , t1.total_sell_count_sa_etfs
     , t1.total_trade_count_sa_etfs
     , t1.total_buy_quantity_sa_etfs
     , t1.total_sell_quantity_sa_etfs
     , t1.total_trade_quantity_sa_etfs
     , t1.total_buy_amount_sa_reits
     , t1.total_sell_amount_sa_reits
     , t1.total_trade_amount_sa_reits
     , t1.total_buy_count_sa_reits
     , t1.total_sell_count_sa_reits
     , t1.total_trade_count_sa_reits
     , t1.total_buy_quantity_sa_reits
     , t1.total_sell_quantity_sa_reits
     , t1.total_trade_quantity_sa_reits
     , t1.total_buy_amount_sa_cefs
     , t1.total_sell_amount_sa_cefs
     , t1.total_trade_amount_sa_cefs
     , t1.total_buy_count_sa_cefs
     , t1.total_sell_count_sa_cefs
     , t1.total_trade_count_sa_cefs
     , t1.total_buy_quantity_sa_cefs
     , t1.total_sell_quantity_sa_cefs
     , t1.total_trade_quantity_sa_cefs
     , t1.total_buy_amount_sa_warrant
     , t1.total_sell_amount_sa_warrant
     , t1.total_trade_amount_sa_warrant
     , t1.total_buy_count_sa_warrant
     , t1.total_sell_count_sa_warrant
     , t1.total_trade_count_sa_warrant
     , t1.total_buy_quantity_sa_warrant
     , t1.total_sell_quantity_sa_warrant
     , t1.total_trade_quantity_sa_warrant
     , t1.total_buy_count_option
     , t1.total_sell_count_option
     , t1.total_trade_count_option
     , t1.total_buy_amount_option
     , t1.total_sell_amount_option
     , t1.total_trade_amount_option
     , t2.montly_trade_count    -- 截止上月月均交易笔数
     , t2.montly_trade_count_us -- 截止上月月均交易笔数-美股
     , t2.montly_trade_count_sa -- 截止上月月均交易笔数-沙股
     , t1.created_by
     , t1.updated_by
     , now() as created_time
     , now() as updated_time
    from tmp_acc t1
    left join tmp_until_last_month_trade_times t2 
    on  coalesce(t1.member_id,'')=coalesce(t2.member_id,'')
    and coalesce(t1.client_id,'')=coalesce(t2.client_id,'')
    """
    ####=========================================================================Code======================================================================================================####
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    #插入数据
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()
