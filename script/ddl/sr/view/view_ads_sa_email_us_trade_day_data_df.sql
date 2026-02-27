--@author:   junpeng.quan
--@time:     2024/3/5 16:26
--@version:  1.0.0
--@desc:     
--@modify:   

CREATE VIEW IF NOT EXISTS sahm_ads.view_ads_sa_email_us_trade_day_data_df
            (
             trade_date COMMENT "交易日期",
             stock_trade_pnum COMMENT "股票交易人数",
             stock_trade_cnt COMMENT "股票交易笔数",
             stock_trade_share COMMENT "股票交易股数",
             stock_trade_balance COMMENT "股票交易金额",
             total_stock_trade_pnum COMMENT "累计股票交易人数",
             total_stock_trade_share COMMENT "累计股票交易股数",
             total_stock_trade_balance COMMENT "累计股票交易金额",
             option_trade_share COMMENT "期权张数",
             option_trade_cnt COMMENT "期权交易笔数",
             option_trade_pnum COMMENT "期权交易人数",
             option_trade_balance COMMENT "期权交易金额",
             total_option_trade_share COMMENT "累计期权交易张数",
             total_option_trade_balance COMMENT "累计期权交易金额",
             total_option_trade_pnum COMMENT "累计期权交易人数",
             trade_pnum COMMENT "当日总交易人数",
             commission COMMENT "当日佣金",
             total_income COMMENT "累计收入"
                )
AS
SELECT a.trade_date
     , COALESCE(a.stock_trade_pnum, 0)           AS stock_trade_pnum
     , COALESCE(a.stock_trade_cnt, 0)            AS stock_trade_cnt
     , COALESCE(a.stock_trade_share, 0)          AS stock_trade_share
     , COALESCE(a.stock_trade_balance, 0)        AS stock_trade_balance
     , COALESCE(a.total_stock_trade_pnum, 0)     AS total_stock_trade_pnum
     , COALESCE(a.total_stock_trade_share, 0)    AS total_stock_trade_share
     , COALESCE(a.total_stock_trade_balance, 0)  AS total_stock_trade_balance
     , COALESCE(a.option_trade_share, 0)         AS option_trade_share
     , COALESCE(a.option_trade_cnt, 0)           AS option_trade_cnt
     , COALESCE(a.option_trade_pnum, 0)          AS option_trade_pnum
     , COALESCE(a.option_trade_balance, 0)       AS option_trade_balance
     , COALESCE(a.total_option_trade_share, 0)   AS total_option_trade_share
     , COALESCE(a.total_option_trade_balance, 0) AS total_option_trade_balance
     , COALESCE(a.total_option_trade_pnum, 0)    AS total_option_trade_pnum
     , COALESCE(a.trade_pnum, 0)                 AS trade_pnum
     , COALESCE(b.commission, 0)                 AS commission
     , COALESCE(b.total_income, 0)               AS total_income
FROM ( -- 委托成交记录相关指标
         SELECT trade_date
              , bitmap_count(stock_trade_client_bm)                                                            AS stock_trade_pnum
              , stock_trade_cnt
              , stock_trade_share
              , stock_trade_balance
              , option_trade_share
              , option_trade_cnt
              , bitmap_count(option_trade_client_bm)                                                           AS option_trade_pnum
              , option_trade_balance
              , trade_pnum
              , bitmap_union_count(stock_trade_client_bm)
                                   OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total_stock_trade_pnum
              , SUM(stock_trade_share)
                    OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)                AS total_stock_trade_share
              , SUM(stock_trade_balance)
                    OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)                AS total_stock_trade_balance
              , SUM(option_trade_share)
                    OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)                AS total_option_trade_share
              , SUM(option_trade_balance)
                    OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)                AS total_option_trade_balance
              , bitmap_union_count(option_trade_client_bm)
                                   OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total_option_trade_pnum
         FROM (
                  SELECT trade_date
                       , bitmap_agg(IF(security_type <> 8192, account_owner_id, NULL))         AS stock_trade_client_bm
                       , bitmap_count(bitmap_agg(IF(security_type <> 8192, entrust_id, NULL))) AS stock_trade_cnt
                       , SUM(IF(security_type <> 8192, quantity, 0))                           AS stock_trade_share
                       , SUM(IF(security_type <> 8192, amount, 0))                             AS stock_trade_balance
                       , SUM(IF(security_type = 8192, quantity, 0))                            AS option_trade_share
                       , bitmap_count(bitmap_agg(IF(security_type = 8192, entrust_id, NULL)))  AS option_trade_cnt
                       , bitmap_agg(IF(security_type = 8192, account_owner_id, NULL))          AS option_trade_client_bm
                       , SUM(IF(security_type = 8192, amount, 0))                              AS option_trade_balance
                       , bitmap_count(bitmap_agg(account_owner_id))                            AS trade_pnum
                  FROM sahm_ods.ods_bss_oms_us_trade_success_entrust
                  WHERE status <> -99
                    AND ((security_type = 8192
                      AND bitand(flag_bit, 2 + 4 + 8) = 0 -- 排除掉行权记录
                             ) OR security_type <> 8192
                      )
                  GROUP BY trade_date
              ) t
     ) a
LEFT JOIN
( -- 订单维度相关指标
    SELECT trade_date
         , commission
         , SUM(commission) OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total_income
    FROM (
             SELECT trade_date
                  , SUM(
                     COALESCE(CAST(GET_JSON_OBJECT(GET_JSON_OBJECT(order_fee, '$.order'), '$.commission') AS DECIMAL(32,9)),
                              0) + COALESCE(CAST(GET_JSON_OBJECT(GET_JSON_OBJECT(order_fee, '$.trade'),
                                                                 '$.commission') AS DECIMAL(32, 9)), 0)) AS commission
             FROM sahm_ods.ods_bss_oms_us_trade_order
             WHERE cumulative_quantity > 0
               AND order_status <> -99
             GROUP BY trade_date
         ) t
) b
ON a.trade_date = b.trade_date;