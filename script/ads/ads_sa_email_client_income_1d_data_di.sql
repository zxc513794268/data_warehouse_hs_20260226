--@author:   junpeng.quan
--@time:     2024/8/12 19:54
--@version:  1.0.0
--@desc:     
--@modify:

--转USD汇率
DROP VIEW IF EXISTS to_usd_rate;

CREATE TEMPORARY VIEW to_usd_rate AS
SELECT balance_log_date
     , origin_currency
     , rate
FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
WHERE balance_log_date <= '${end_date}'
  AND data_status = 1
  AND exchange_rate_type = 2
  AND calculate_method = 0
  AND dest_currency = 'USD';

-- 交易收入相关
DROP VIEW IF EXISTS trade_income;

CREATE TEMPORARY VIEW trade_income AS
SELECT init_date
     , trade_date
     , money_type
     , exchange_type
     , SUM(entrust_cnt)                  AS entrust_cnt
     , SUM(total_quantity)               AS quantity
     , SUM(ABS(clear_balance - balance)) AS total_fee
     , SUM(fare0)                        AS fare0
     , SUM(fare1)                        AS fare1
     , SUM(fare2)                        AS fare2
     , SUM(fare3)                        AS fare3
     , SUM(fare4)                        AS fare4
     , SUM(fare5)                        AS fare5
     , SUM(fare6)                        AS fare6
     , SUM(fare7)                        AS fare7
     , SUM(fare8)                        AS fare8
     , SUM(farex)                        AS farex
     , SUM(fare9)                        AS fare9
     , SUM(fare0_actual)                 AS fare0_actual
FROM sahm_dws.dws_sas_trd_client_trade_success_detail_di
WHERE ds BETWEEN '${start_date}' AND '${end_date}'
  AND status IN (1, 5) -- 非成交纠正
GROUP BY init_date
       , trade_date
       , money_type
       , exchange_type;

-- 沙股融资收入
DROP VIEW IF EXISTS sa_margin_income;

CREATE TEMPORARY VIEW sa_margin_income AS
SELECT init_date
     , init_date           AS trade_date
     , 'SA'                AS exchange_type -- 沙股
     , money_type
     , SUM(CASE
               WHEN transfer_biz_type IN (514, 515) THEN ABS(occur_balance)
               ELSE 0 END) AS penalty       -- 沙股融资Free Margin收入
     , SUM(CASE
               WHEN transfer_biz_type IN (510, 511, 512, 513) THEN ABS(occur_balance)
               ELSE 0 END) AS short_penalty --  沙股融资Murabaha收入
FROM sahm_dws.dws_sas_trd_client_fund_jour_di
WHERE ds BETWEEN '${start_date}' AND '${end_date}'
  AND transfer_biz_type IN (510, 511, 512, 513, 514, 515)
GROUP BY init_date
       , money_type;


-- 美股融资收入
DROP VIEW IF EXISTS us_margin_income;

CREATE TEMPORARY VIEW us_margin_income AS
SELECT init_date
     , init_date                                      AS trade_date
     , 'P'                                            AS exchange_type
     , money_type
     , SUM(auto_penalty + adjust_penalty)             AS penalty       -- 融资利息
     , SUM(auto_short_penalty + adjust_short_penalty) AS short_penalty --  融券利息
FROM sahm_dws.dws_sas_ast_client_penalty_inf_di
WHERE ds BETWEEN '${start_date}' AND '${end_date}'
  AND ((auto_penalty + adjust_penalty <> 0) OR (auto_short_penalty + adjust_short_penalty <> 0))
GROUP BY init_date
       , money_type;


-- 数据写入表中
INSERT OVERWRITE TABLE sahm_ads.ads_sa_email_client_income_1d_data_di PARTITION (ds)
SELECT t.init_date
     , t.trade_date
     , t.money_type
     , t.exchange_type
     , t.entrust_cnt
     , t.quantity
     , t.total_fee
     , t.fare0
     , t.fare1
     , t.fare2
     , t.fare3
     , t.fare4
     , t.fare5
     , t.fare6
     , t.fare7
     , t.fare8
     , t.farex
     , t.fare9
     , t.fare0_actual
     , t.penalty
     , t.short_penalty
     , `if`(t.money_type = 'USD', 1, r.rate) AS to_usd_rate
     , created_time
     , ds
FROM (
         SELECT init_date
              , trade_date
              , money_type
              , exchange_type
              , COALESCE(entrust_cnt, 0)  AS entrust_cnt
              , COALESCE(quantity, 0)     AS quantity
              , COALESCE(total_fee, 0)    AS total_fee
              , COALESCE(fare0, 0)        AS fare0
              , COALESCE(fare1, 0)        AS fare1
              , COALESCE(fare2, 0)        AS fare2
              , COALESCE(fare3, 0)        AS fare3
              , COALESCE(fare4, 0)        AS fare4
              , COALESCE(fare5, 0)        AS fare5
              , COALESCE(fare6, 0)        AS fare6
              , COALESCE(fare7, 0)        AS fare7
              , COALESCE(fare8, 0)        AS fare8
              , COALESCE(farex, 0)        AS farex
              , COALESCE(fare9, 0)        AS fare9
              , COALESCE(fare0_actual, 0) AS fare0_actual
              , 0                         AS penalty
              , 0                         AS short_penalty
              , `current_timestamp`()     AS created_time
              , init_date                 AS ds
         FROM trade_income
         UNION ALL
         SELECT init_date
              , trade_date
              , money_type
              , exchange_type
              , 0                          AS entrust_cnt
              , 0                          AS quantity
              , 0                          AS total_fee
              , 0                          AS fare0
              , 0                          AS fare1
              , 0                          AS fare2
              , 0                          AS fare3
              , 0                          AS fare4
              , 0                          AS fare5
              , 0                          AS fare6
              , 0                          AS fare7
              , 0                          AS fare8
              , 0                          AS farex
              , 0                          AS fare9
              , 0                          AS fare0_actual
              , COALESCE(penalty, 0)       AS penalty
              , COALESCE(short_penalty, 0) AS short_penalty
              , `current_timestamp`()      AS created_time
              , init_date                  AS ds
         FROM (
                  SELECT init_date
                       , trade_date
                       , exchange_type
                       , money_type
                       , penalty       -- 融资利息
                       , short_penalty --  融券利息
                  FROM sa_margin_income
                  UNION ALL
                  SELECT init_date
                       , trade_date
                       , exchange_type
                       , money_type
                       , penalty       -- 融资利息
                       , short_penalty --  融券利息
                  FROM us_margin_income
              )
     ) t
LEFT JOIN to_usd_rate r
ON t.init_date = r.balance_log_date AND t.money_type = r.origin_currency;