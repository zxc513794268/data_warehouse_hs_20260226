-- #!/usr/bin/python
-- # -*- coding: utf-8 -*-
-- #**************************************************************************************************
-- # Program Name          : mv_ads_sa_user_profile_transaction_information_di
-- # Program Version       : V1.00
-- # Function Description  : ads_user_profile
-- # Business Description  : sahm 用户标签--交易信息
-- # Parameter Description : 物化视图
-- # Execution Frequency   ：DAY
-- # Author                : Byron.wu
-- # Create Date           : 2024-05-27
-- # Data Source           :
-- # LOG                   :
-- # 初始化数据              :REFRESH  MATERIALIZED VIEW sahm_ads.mv_ads_sa_user_profile_transaction_information_di ;
-- # **************************************************************************************************

DROP MATERIALIZED VIEW IF EXISTS sahm_ads.mv_ads_sa_user_profile_transaction_information_di;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_sa_user_profile_transaction_information_di
(
    init_date                          COMMENT  '营业日期'
    ,trade_date                        COMMENT  '交易日期'
    ,member_id                         COMMENT  '用户ID'
    ,client_id                         COMMENT  '客户号'
    ,total_buy_amount                  COMMENT  '累计买入金额'
    ,total_sell_amount                 COMMENT  '累计卖出金额'
    ,total_trade_amount                COMMENT  '累计交易金额'
    ,total_buy_count                   COMMENT  '累计买入笔数'
    ,total_sell_count                  COMMENT  '累计卖出金额'
    ,total_trade_count                 COMMENT  '累计交易笔数'
    ,total_buy_quantity                COMMENT  '累计买入股数'
    ,total_sell_quantity               COMMENT  '累计卖出股数'
    ,total_trade_quantity              COMMENT  '累计交易股数'
    ,total_buy_amount_us               COMMENT  '累计买入金额-美股'
    ,total_sell_amount_us              COMMENT  '累计卖出金额-美股'
    ,total_trade_amount_us             COMMENT  '累计交易金额-美股'
    ,total_buy_count_us                COMMENT  '累计买入笔数-美股'
    ,total_sell_count_us               COMMENT  '累计卖出笔数-美股'
    ,total_trade_count_us              COMMENT  '累计交易笔数-美股'
    ,total_buy_quantity_us             COMMENT  '累计买入股数-美股'
    ,total_sell_quantity_us            COMMENT  '累计卖出股数-美股'
    ,total_trade_quantity_us           COMMENT  '累计交易股数-美股'
    ,total_buy_amount_sa               COMMENT  '累计买入金额-沙股'
    ,total_sell_amount_sa              COMMENT  '累计卖出金额-沙股'
    ,total_trade_amount_sa             COMMENT  '累计交易金额-沙股'
    ,total_buy_count_sa                COMMENT  '累计买入笔数-沙股'
    ,total_sell_count_sa               COMMENT  '累计卖出笔数-沙股'
    ,total_trade_count_sa              COMMENT  '累计交易笔数-沙股'
    ,total_buy_quantity_sa             COMMENT  '累计买入股数-沙股'
    ,total_sell_quantity_sa            COMMENT  '累计卖出股数-沙股'
    ,total_trade_quantity_sa           COMMENT  '累计交易股数-沙股'
    ,total_option_buy_volume           COMMENT  '累计期权买入张数'
    ,total_option_sell_volume          COMMENT  '累计期权卖出张数'
    ,total_option_trade_volume         COMMENT  '累计期权交易张数'
    ,total_buy_amount_stock_all        COMMENT  '累计买入金额(除期权,下同)'
    ,total_sell_amount_stock_all       COMMENT  '累计卖出金额'
    ,total_trade_amount_stock_all      COMMENT  '累计交易金额'
    ,total_buy_count_stock_all         COMMENT  '累计买入笔数'
    ,total_sell_count_stock_all        COMMENT  '累计卖出金额'
    ,total_trade_count_stock_all       COMMENT  '累计交易笔数'
    ,total_buy_quantity_stock_all      COMMENT  '累计买入股数'
    ,total_sell_quantity_stock_all     COMMENT  '累计卖出股数'
    ,total_trade_quantity_stock_all    COMMENT  '累计交易股数'
    ,total_buy_amount_us_stock_all     COMMENT  '累计买入金额-美股'
    ,total_sell_amount_us_stock_all    COMMENT  '累计卖出金额-美股'
    ,total_trade_amount_us_stock_all   COMMENT  '累计交易金额-美股'
    ,total_buy_count_us_stock_all      COMMENT  '累计买入笔数-美股'
    ,total_sell_count_us_stock_all     COMMENT  '累计卖出笔数-美股'
    ,total_trade_count_us_stock_all    COMMENT  '累计交易笔数-美股'
    ,total_buy_quantity_us_stock_all   COMMENT  '累计买入股数-美股'
    ,total_sell_quantity_us_stock_all  COMMENT  '累计卖出股数-美股'
    ,total_trade_quantity_us_stock_al  COMMENT  '累计交易股数-美股'
    ,total_buy_amount_sa_stock_all     COMMENT  '累计买入金额-沙股'
    ,total_sell_amount_sa_stock_all    COMMENT  '累计卖出金额-沙股'
    ,total_trade_amount_sa_stock_all   COMMENT  '累计交易金额-沙股'
    ,total_buy_count_sa_stock_all      COMMENT  '累计买入笔数-沙股'
    ,total_sell_count_sa_stock_all     COMMENT  '累计卖出笔数-沙股'
    ,total_trade_count_sa_stock_all    COMMENT  '累计交易笔数-沙股'
    ,total_buy_quantity_sa_stock_all   COMMENT  '累计买入股数-沙股'
    ,total_sell_quantity_sa_stock_all  COMMENT  '累计卖出股数-沙股'
    ,total_trade_quantity_sa_stock_al  COMMENT  '累计交易股数-沙股'
    ,total_buy_amount_stock            COMMENT  '累计买入金额(正股,下同)'
    ,total_sell_amount_stock           COMMENT  '累计卖出金额'
    ,total_trade_amount_stock          COMMENT  '累计交易金额'
    ,total_buy_count_stock             COMMENT  '累计买入笔数'
    ,total_sell_count_stock            COMMENT  '累计卖出笔数'
    ,total_trade_count_stock           COMMENT  '累计交易笔数'
    ,total_buy_quantity_stock          COMMENT  '累计买入股数'
    ,total_sell_quantity_stock         COMMENT  '累计卖出股数'
    ,total_trade_quantity_stock        COMMENT  '累计交易股数'
    ,total_buy_amount_us_stock         COMMENT  '累计买入金额-美股'
    ,total_sell_amount_us_stock        COMMENT  '累计卖出金额-美股'
    ,total_trade_amount_us_stock       COMMENT  '累计交易金额-美股'
    ,total_buy_count_us_stock          COMMENT  '累计买入笔数-美股'
    ,total_sell_count_us_stock         COMMENT  '累计卖出笔数-美股'
    ,total_trade_count_us_stock        COMMENT  '累计交易笔数-美股'
    ,total_buy_quantity_us_stock       COMMENT  '累计买入股数-美股'
    ,total_sell_quantity_us_stock      COMMENT  '累计卖出股数-美股'
    ,total_trade_quantity_us_stock     COMMENT  '累计交易股数-美股'
    ,total_buy_amount_sa_stock         COMMENT  '累计买入金额-沙股'
    ,total_sell_amount_sa_stock        COMMENT  '累计卖出金额-沙股'
    ,total_trade_amount_sa_stock       COMMENT  '累计交易金额-沙股'
    ,total_buy_count_sa_stock          COMMENT  '累计买入笔数-沙股'
    ,total_sell_count_sa_stock         COMMENT  '累计卖出笔数-沙股'
    ,total_trade_count_sa_stock        COMMENT  '累计交易笔数-沙股'
    ,total_buy_quantity_sa_stock       COMMENT  '累计买入股数-沙股'
    ,total_sell_quantity_sa_stock      COMMENT  '累计卖出股数-沙股'
    ,total_trade_quantity_sa_stock     COMMENT  '累计交易股数-沙股'
    ,total_buy_amount_us_etfs          COMMENT  '累计买入金额'
    ,total_sell_amount_us_etfs         COMMENT  '累计卖出金额'
    ,total_trade_amount_us_etfs        COMMENT  '累计买入金额'
    ,total_buy_count_us_etfs           COMMENT  '累计买入笔数'
    ,total_sell_count_us_etfs          COMMENT  '累计卖出笔数'
    ,total_trade_count_us_etfs         COMMENT  '累计交易笔数'
    ,total_buy_quantity_us_etfs        COMMENT  '累计买入股数'
    ,total_sell_quantity_us_etfs       COMMENT  '累计卖出股数'
    ,total_trade_quantity_us_etfs      COMMENT  '累计交易股数'
    ,total_buy_amount_us_otc           COMMENT  '累计买入金额'
    ,total_sell_amount_us_otc          COMMENT  '累计卖出金额'
    ,total_trade_amount_us_otc         COMMENT  '累计交易金额'
    ,total_buy_count_us_otc            COMMENT  '累计买入笔数'
    ,total_sell_count_us_otc           COMMENT  '累计卖出笔数'
    ,total_trade_count_us_otc          COMMENT  '累计交易笔数'
    ,total_buy_quantity_us_otc         COMMENT  '累计买入股数'
    ,total_sell_quantity_us_otc        COMMENT  '累计卖出股数'
    ,total_trade_quantity_us_otc       COMMENT  '累计交易股数'
    ,total_buy_amount_us_turbo         COMMENT  '累计买入金额'
    ,total_sell_amount_us_turbo        COMMENT  '累计卖出金额'
    ,total_trade_amount_us_turbo       COMMENT  '累计交易金额'
    ,total_buy_count_us_turbo          COMMENT  '累计买入笔数'
    ,total_sell_count_us_turbo         COMMENT  '累计卖出笔数'
    ,total_trade_count_us_turbo        COMMENT  '累计交易笔数'
    ,total_buy_quantity_us_turbo       COMMENT  '累计买入股数'
    ,total_sell_quantity_us_turbo      COMMENT  '累计卖出股数'
    ,total_trade_quantity_us_turbo     COMMENT  '累计交易股数'
    ,total_buy_amount_sa_etfs          COMMENT  '累计买入金额'
    ,total_sell_amount_sa_etfs         COMMENT  '累计卖出金额'
    ,total_trade_amount_sa_etfs        COMMENT  '累计交易金额'
    ,total_buy_count_sa_etfs           COMMENT  '累计买入笔数'
    ,total_sell_count_sa_etfs          COMMENT  '累计卖出笔数'
    ,total_trade_count_sa_etfs         COMMENT  '累计交易笔数'
    ,total_buy_quantity_sa_etfs        COMMENT  '累计买入股数'
    ,total_sell_quantity_sa_etfs       COMMENT  '累计卖出股数'
    ,total_trade_quantity_sa_etfs      COMMENT  '累计交易股数'
    ,total_buy_amount_sa_reits         COMMENT  '累计买入金额'
    ,total_sell_amount_sa_reits        COMMENT  '累计卖出金额'
    ,total_trade_amount_sa_reits       COMMENT  '累计交易金额'
    ,total_buy_count_sa_reits          COMMENT  '累计买入笔数'
    ,total_sell_count_sa_reits         COMMENT  '累计卖出笔数'
    ,total_trade_count_sa_reits        COMMENT  '累计交易笔数'
    ,total_buy_quantity_sa_reits       COMMENT  '累计买入股数'
    ,total_sell_quantity_sa_reits      COMMENT  '累计卖出股数'
    ,total_trade_quantity_sa_reits     COMMENT  '累计交易股数'
    ,total_buy_amount_sa_cefs          COMMENT  '累计买入金额'
    ,total_sell_amount_sa_cefs         COMMENT  '累计卖出金额'
    ,total_trade_amount_sa_cefs        COMMENT  '累计交易金额'
    ,total_buy_count_sa_cefs           COMMENT  '累计买入笔数'
    ,total_sell_count_sa_cefs          COMMENT  '累计卖出笔数'
    ,total_trade_count_sa_cefs         COMMENT  '累计交易笔数'
    ,total_buy_quantity_sa_cefs        COMMENT  '累计买入股数'
    ,total_sell_quantity_sa_cefs       COMMENT  '累计卖出股数'
    ,total_trade_quantity_sa_cefs      COMMENT  '累计交易股数'
    ,total_buy_amount_sa_warrant       COMMENT  '累计买入金额'
    ,total_sell_amount_sa_warrant      COMMENT  '累计卖出金额'
    ,total_trade_amount_sa_warrant     COMMENT  '累计交易金额'
    ,total_buy_count_sa_warrant        COMMENT  '累计买入笔数'
    ,total_sell_count_sa_warrant       COMMENT  '累计卖出笔数'
    ,total_trade_count_sa_warrant      COMMENT  '累计交易笔数'
    ,total_buy_quantity_sa_warrant     COMMENT  '累计买入股数'
    ,total_sell_quantity_sa_warrant    COMMENT  '累计卖出股数'
    ,total_trade_quantity_sa_warrant   COMMENT  '累计交易股数'
    ,rate                              COMMENT  'USD换汇SAR的账面汇率(监控是否汇率正常)'
    ,created_by                        COMMENT  '创建人'
    ,updated_by                        COMMENT  '更新人'
    ,created_time                      COMMENT  '创建时间'
    ,updated_time                      COMMENT  '更新时间'
) COMMENT "用户画像标签-交易信息"
DISTRIBUTED BY HASH(`member_id`) BUCKETS 3
REFRESH ASYNC  START('2024-05-31 04:00:00') EVERY (interval 8 hour)
PARTITION BY `init_date`
PROPERTIES (
    "auto_refresh_partitions_limit" = "20"
)
AS
WITH t_rate AS
(
    SELECT  balance_log_date
           ,cast(MAX(if(calculate_method = 1,1/rate,rate)) as decimal(32,9)) AS rate
    FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
    WHERE exchange_rate_type = 2
    AND origin_money_type = 4
    AND dest_money_type = 32
    GROUP BY  balance_log_date
)
SELECT
      init_date
     ,str_to_date(trade_date,'%Y-%m-%d')                                                                                                           AS trade_date
     ,member_id                                                                                                                                    AS member_id
     ,client_id                                                                                                                                    AS client_id
-- 交易合计:汇总
     ,coalesce(SUM(case WHEN entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0)                      AS total_buy_amount
     ,coalesce(SUM(case WHEN entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0)                      AS total_sell_amount
     ,coalesce(SUM(IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance)) ,0)                                                             AS total_trade_amount
     ,coalesce(SUM(case WHEN entrust_bs IN (1,3) THEN trade_cnt end),0)                                                                          AS total_buy_count
     ,coalesce(SUM(case WHEN entrust_bs IN (2,4) THEN trade_cnt end),0)                                                                          AS total_sell_count
     ,coalesce(SUM(trade_cnt) ,0)                                                                                                                AS total_trade_count
     ,coalesce(SUM(case WHEN entrust_bs IN (1,3) AND stock_type <> 'OPTION' THEN trade_amount end) ,0)                                             AS total_buy_quantity
     ,coalesce(SUM(case WHEN entrust_bs IN (2,4) AND stock_type <> 'OPTION' THEN trade_amount end) ,0)                                             AS total_sell_quantity
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' THEN trade_amount end ) ,0)                                                                    AS total_trade_quantity
-- 交易合计:美股
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_us
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_us
     ,coalesce(SUM(case WHEN exchange_type = 'P' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0)                      AS total_trade_amount_us
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                                                 AS total_buy_count_us
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                                                 AS total_sell_count_us
     ,coalesce(SUM(case WHEN exchange_type = 'P' THEN trade_cnt end) ,0)                                                                         AS total_trade_count_us
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                     AS total_buy_quantity_us
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                     AS total_sell_quantity_us
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' THEN trade_amount end) ,0)                                             AS total_trade_quantity_us
-- 交易合计:沙股
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_sa
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_sa
     ,coalesce(SUM(case WHEN exchange_type = 'SA' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0)                     AS total_trade_amount_sa
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                                                AS total_buy_count_sa
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                                                AS total_sell_count_sa
     ,coalesce(SUM(case WHEN exchange_type = 'SA' THEN trade_cnt end) ,0)                                                                        AS total_trade_count_sa
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                    AS total_buy_quantity_sa
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                    AS total_sell_quantity_sa
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' THEN trade_amount end) ,0)                                            AS total_trade_quantity_sa
-- 期权
     ,coalesce(SUM(case WHEN stock_type = 'OPTION' AND entrust_bs IN (1,3) THEN trade_amount end),0)                                               AS total_option_buy_volume
     ,coalesce(SUM(case WHEN stock_type = 'OPTION' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                                              AS total_option_sell_volume
     ,coalesce(SUM(case WHEN stock_type = 'OPTION' THEN trade_amount end) ,0)                                                                      AS total_option_trade_volume
-- 股票合计:汇总
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_stock_all
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_stock_all
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0)                   AS total_trade_amount_stock_all
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN trade_cnt end),0)                                               AS total_buy_count_stock_all
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN trade_cnt end),0)                                               AS total_sell_count_stock_all
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' THEN trade_cnt end) ,0)                                                                      AS total_trade_count_stock_all
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                                             AS total_buy_quantity_stock_all
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                                             AS total_sell_quantity_stock_all
     ,coalesce(SUM(case WHEN stock_type <> 'OPTION' THEN trade_amount end) ,0)                                                                     AS total_trade_quantity_stock_all
-- 股票合计:美股
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_us_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_us_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_us_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN trade_cnt end),0)                       AS total_buy_count_us_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN trade_cnt end),0)                       AS total_sell_count_us_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' THEN trade_cnt end) ,0)                                              AS total_trade_count_us_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                     AS total_buy_quantity_us_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                     AS total_sell_quantity_us_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_type <> 'OPTION' THEN trade_amount end) ,0)                                             AS total_trade_quantity_us_stock_all
-- 股票合计:沙股
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_sa_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_sa_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_sa_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN trade_cnt end),0)                      AS total_buy_count_sa_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN trade_cnt end),0)                      AS total_sell_count_sa_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' THEN trade_cnt end) ,0)                                             AS total_trade_count_sa_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                    AS total_buy_quantity_sa_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                    AS total_sell_quantity_sa_stock_all
     ,coalesce(SUM(case WHEN exchange_type = 'SA' AND stock_type <> 'OPTION' THEN trade_amount end) ,0)                                            AS total_trade_quantity_sa_stock_all
-- 正股:汇总
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0)                     AS total_trade_amount_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                                                AS total_buy_count_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                                                AS total_sell_count_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' THEN trade_cnt end) ,0)                                                                        AS total_trade_count_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                                               AS total_buy_quantity_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                                               AS total_sell_quantity_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' THEN trade_amount end) ,0)                                                                       AS total_trade_quantity_stock
-- 正股:美股正股
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_us_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_us_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_us_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                        AS total_buy_count_us_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                        AS total_sell_count_us_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' THEN trade_cnt end) ,0)                                                AS total_trade_count_us_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                       AS total_buy_quantity_us_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                       AS total_sell_quantity_us_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'P' THEN trade_amount end) ,0)                                               AS total_trade_quantity_us_stock
-- 正股:沙股正股
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_sa_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_sa_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_sa_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                       AS total_buy_count_sa_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                       AS total_sell_count_sa_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' THEN trade_cnt end) ,0)                                               AS total_trade_count_sa_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                      AS total_buy_quantity_sa_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                      AS total_sell_quantity_sa_stock
     ,coalesce(SUM(case WHEN stock_type = 'STOCK' AND exchange_type = 'SA' THEN trade_amount end) ,0)                                              AS total_trade_quantity_sa_stock
-- 美股-etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_us_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_us_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_us_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                          AS total_buy_count_us_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                          AS total_sell_count_us_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' THEN trade_cnt end) ,0)                                                  AS total_trade_count_us_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                         AS total_buy_quantity_us_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                         AS total_sell_quantity_us_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'P' THEN trade_amount end) ,0)                                                 AS total_trade_quantity_us_etfs
-- 美股-otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_us_otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_us_otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_us_otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                            AS total_buy_count_us_otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                            AS total_sell_count_us_otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 THEN trade_cnt end) ,0)                                                    AS total_trade_count_us_otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                           AS total_buy_quantity_us_otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                           AS total_sell_quantity_us_otc
     ,coalesce(SUM(case WHEN exchange_type = 'P' AND stock_plate = 32 THEN trade_amount end) ,0)                                                   AS total_trade_quantity_us_otc
-- 美股-涡轮
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_us_turbo
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_us_turbo
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_us_turbo
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                         AS total_buy_count_us_turbo
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                         AS total_sell_count_us_turbo
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' THEN trade_cnt end) ,0)                                                 AS total_trade_count_us_turbo
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                        AS total_buy_quantity_us_turbo
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                        AS total_sell_quantity_us_turbo
     ,coalesce(SUM(case WHEN stock_type = 'WRNT' AND exchange_type = 'P' THEN trade_amount end) ,0)                                                AS total_trade_quantity_us_turbo
-- 沙股-etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_sa_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_sa_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_sa_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                         AS total_buy_count_sa_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                         AS total_sell_count_sa_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' THEN trade_cnt end) ,0)                                                 AS total_trade_count_sa_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                        AS total_buy_quantity_sa_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                        AS total_sell_quantity_sa_etfs
     ,coalesce(SUM(case WHEN stock_type = 'ETF' AND exchange_type = 'SA' THEN trade_amount end) ,0)                                                AS total_trade_quantity_sa_etfs
-- 沙股-reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_sa_reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_sa_reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_sa_reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                        AS total_buy_count_sa_reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                        AS total_sell_count_sa_reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' THEN trade_cnt end) ,0)                                                AS total_trade_count_sa_reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                       AS total_buy_quantity_sa_reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                       AS total_sell_quantity_sa_reits
     ,coalesce(SUM(case WHEN stock_type = 'REIT' AND exchange_type = 'SA' THEN trade_amount end) ,0)                                               AS total_trade_quantity_sa_reits
-- 沙股-cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_sa_cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_sa_cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_sa_cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                         AS total_buy_count_sa_cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                         AS total_sell_count_sa_cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' THEN trade_cnt end) ,0)                                                 AS total_trade_count_sa_cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                        AS total_buy_quantity_sa_cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                        AS total_sell_quantity_sa_cefs
     ,coalesce(SUM(case WHEN stock_type = 'CEF' AND exchange_type = 'SA' THEN trade_amount end) ,0)                                                AS total_trade_quantity_sa_cefs
-- 沙股-权证
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_buy_amount_sa_warrant
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_sell_amount_sa_warrant
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' THEN IF(money_type = 'USD',trade_balance*t_rate.rate,trade_balance) end) ,0) AS total_trade_amount_sa_warrant
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_cnt end) ,0)                       AS total_buy_count_sa_warrant
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_cnt end) ,0)                       AS total_sell_count_sa_warrant
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' THEN trade_cnt end) ,0)                                               AS total_trade_count_sa_warrant
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (1,3) THEN trade_amount end) ,0)                      AS total_buy_quantity_sa_warrant
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' AND entrust_bs IN (2,4) THEN trade_amount end) ,0)                      AS total_sell_quantity_sa_warrant
     ,coalesce(SUM(case WHEN stock_type = 'RIGHT' AND exchange_type = 'SA' THEN trade_amount end) ,0)                                              AS total_trade_quantity_sa_warrant
     ,max(t_rate.rate)                                                                                                                             AS rate
     ,'system'                                                                                                                                     AS created_by
     ,'system'                                                                                                                                     AS updated_by
     ,now()                                                                                                                                        AS created_time
     ,now()                                                                                                                                        AS updated_time
FROM sahm_ads.ads_sa_data_client_trade_detail_data_di t
left join t_rate
on t.init_date=t_rate.balance_log_date
where t.status in (1,5)
GROUP BY  init_date,trade_date,member_id,client_id
order by init_date,trade_date,member_id
