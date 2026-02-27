--@author:   junpeng.quan
--@time:     2024/7/19 20:18
--@version:  1.0.0
--@desc:     
--@modify:

-- 账面汇率
DROP VIEW IF EXISTS exchange_rate;

CREATE TEMPORARY VIEW exchange_rate AS
SELECT balance_log_date
     , dest_currency
     , origin_currency
     , rate
FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
WHERE balance_log_date <= '${end_date}'
  AND data_status = 1
  AND exchange_rate_type = 2
  AND calculate_method = 0;


-- 交易收入
DROP VIEW IF EXISTS trade_income;

CREATE TEMPORARY VIEW trade_income AS
SELECT exchange_type
     , SUM((trade_fare0_stock + trade_fare0_der) * rate)                                               AS trade_fare0_stock
     , SUM((trade_fare0_other) * rate)                                                                 AS trade_fare0_option
     , SUM((penalty + short_penalty) * rate)                                                           AS penalty
     , SUM((trade_fare0_stock + trade_fare0_der + trade_fare0_other + penalty + short_penalty) * rate) AS total_income
FROM (
         SELECT exchange_type
              , trade_fare0_stock
              , trade_fare0_der
              , trade_fare0_other
              , penalty
              , short_penalty
              , `if`(ci.money_type = 'USD', 1, er.rate) AS rate
         FROM sahm_ads.ads_sa_data_client_income_data_di ci
         LEFT JOIN exchange_rate er
         ON ci.init_date = er.balance_log_date AND ci.money_type = er.origin_currency AND er.dest_currency = 'USD'
         WHERE ds BETWEEN '${start_date}' AND DATE_FORMAT(DATE_ADD('${end_date}', 7), 'yyyy-MM-dd')
           AND trade_date BETWEEN '${start_date}' AND '${end_date}'
     )
GROUP BY exchange_type;


-- 佣金arpu值
DROP VIEW IF EXISTS commission_arpu;

CREATE TEMPORARY VIEW commission_arpu AS
SELECT SUM(ci.trade_fare0)                                 AS trade_fare0_td -- 交易佣金历史至今
     , SUM(IF(f.member_id IS NOT NULL, ci.trade_fare0, 0)) AS trade_fare0_cm -- 交易佣金当前自然月新入资
FROM (
         SELECT trade_date
              , member_id
              , SUM((trade_fare0_stock + trade_fare0_der + trade_fare0_other) *
                    IF(money_type = 'USD', 1, er.rate)) AS trade_fare0
         FROM sahm_ads.ads_sa_data_client_income_data_member_di ci
         LEFT JOIN exchange_rate er
         ON ci.init_date = er.balance_log_date AND ci.money_type = er.origin_currency AND er.dest_currency = 'USD'
         WHERE ds <= DATE_FORMAT(DATE_ADD('${end_date}', 7), 'yyyy-MM-dd')
           AND trade_date <= '${end_date}'
         GROUP BY trade_date
                , member_id
     ) ci
LEFT JOIN
(
    SELECT member_id
    FROM sahm_dws.dws_sas_pub_user_first_data_df
    WHERE assets_in_date <= '${end_date}'
      AND SUBSTR(assets_in_date, 1, 7) = SUBSTR('${start_date}', 1, 7)
) f
ON ci.member_id = f.member_id AND SUBSTR(ci.trade_date, 1, 7) = SUBSTR('${start_date}', 1, 7);

-- 交易数据
DROP VIEW IF EXISTS trade_detail;

CREATE TEMPORARY VIEW trade_detail AS
SELECT trade_date
     , member_id
     , exchange_type
     , stock_type
     , entrust_bs
     , stock_code
     , CASE
           WHEN exchange_type = 'P' AND stock_type <> 'OPTION' THEN 'US STOCK'
           WHEN exchange_type = 'P' AND stock_type = 'OPTION' THEN 'US OPTION'
           ELSE exchange_type END             AS market
     , ds
     , entrust_cnt
     , money_type
     , balance
     , fare0
     , `if`(t.money_type = 'USD', 1, er.rate) AS to_usd_rate
FROM sahm_dws.dws_sas_trd_client_trade_success_detail_di t
LEFT JOIN exchange_rate er
ON t.init_date = er.balance_log_date AND t.money_type = er.origin_currency AND er.dest_currency = 'USD'
WHERE ds <= DATE_FORMAT(DATE_ADD('${end_date}', 7), 'yyyy-MM-dd')
  AND trade_date <= '${end_date}'
  AND status IN (1, 5) -- 成交纠正状态
  AND ((flag_bit & (2 + 4 + 8) = 0 AND security_type = 8192) OR security_type <> 8192)
;

-- 非羊毛用户
DROP VIEW IF EXISTS non_wool_user;

CREATE TEMPORARY VIEW non_wool_user AS
SELECT member_id
FROM trade_detail
WHERE NOT (stock_code IN ('SNAP', 'LCID', 'AAPL') AND entrust_bs IN (2, 4))
GROUP BY member_id;

-- 交易数据(排除羊毛用户)
DROP VIEW IF EXISTS non_wool_trade_detail;

CREATE TEMPORARY VIEW non_wool_trade_detail AS
SELECT td.trade_date
     , td.member_id
     , td.exchange_type
     , td.stock_type
     , td.entrust_bs
     , td.stock_code
     , td.market
     , td.ds
     , td.entrust_cnt
     , td.money_type
     , td.fare0
     , td.to_usd_rate
     , td.balance
FROM trade_detail td
INNER JOIN non_wool_user nwu
ON td.member_id = nwu.member_id
;

-- 多次调用数据进行缓存
CACHE TABLE non_wool_trade_detail;

-- 历史交易用户(非羊毛用户)
DROP VIEW IF EXISTS trade_data_non_wool_his;

CREATE TEMPORARY VIEW trade_data_non_wool_his AS
SELECT market
     , member_id
     , MIN(trade_date) AS first_trade_date
FROM non_wool_trade_detail
GROUP BY market
       , member_id;

-- 出入金数据
DROP VIEW IF EXISTS asset_jour;

CREATE TEMPORARY VIEW asset_jour AS
SELECT DATE_FORMAT(occur_time, 'yyyy-MM-dd')               AS init_date
     , member_id
     , business_type
     , actual_balance * IF(money_type = 'SAR', 1, er.rate) AS actual_balance
FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di aj
LEFT JOIN exchange_rate er
ON SUBSTR(aj.occur_time, 1, 10) = er.balance_log_date AND aj.money_type = er.origin_currency AND
   er.dest_currency = 'SAR'
WHERE ds = '${end_date}'
  AND business_type IN (1, 2, 3, 4);

-- 用户当前资产
DROP VIEW IF EXISTS asset_inf;

CREATE TEMPORARY VIEW asset_inf AS
SELECT member_id
     , SUM(current_net_balance * IF(money_type = 'SAR', 1, er.rate)) AS current_net_balance
FROM sahm_dws.dws_sas_ast_client_asset_inf_di ai
LEFT JOIN exchange_rate er
ON ai.init_date = er.balance_log_date AND ai.money_type = er.origin_currency AND
   er.dest_currency = 'SAR'
WHERE ds = '${end_date}'
GROUP BY member_id;


-- 用户出入金首次行为数据
DROP VIEW IF EXISTS first_asset_jour;

CREATE TEMPORARY VIEW first_asset_jour AS
SELECT member_id
     , MIN(IF(business_type IN (1, 3), init_date, NULL))   AS asset_in_date
     , MIN(IF(business_type IN (2, 4), init_date, NULL))   AS asset_out_date
     , MAX(IF(business_type IN (1, 3) AND init_date BETWEEN '${start_date}' AND '${end_date}', 1,
              0))                                          AS curr_asset_in
     , MAX(IF(business_type IN (2, 4) AND init_date BETWEEN '${start_date}' AND '${end_date}', 1,
              0))                                          AS curr_asset_out
     , SUM(IF(business_type IN (1, 3), actual_balance, 0)) AS asset_in_balance
     , MIN(IF(business_type = 3, init_date, NULL))         AS transfer_in_date
     , SUM(IF(business_type IN (2, 4) AND init_date BETWEEN '${start_date}' AND '${end_date}', actual_balance,
              0))                                          AS curr_asset_out_balance
FROM asset_jour
GROUP BY member_id;

-- 出金流失指标
DROP VIEW IF EXISTS withdraw_loss;

CREATE TEMPORARY VIEW withdraw_loss AS
SELECT COUNT(DISTINCT IF(nwu.member_id IS NOT NULL AND faj.asset_in_date IS NOT NULL,
                         faj.member_id, NULL))                        AS withdraw_loss_pnum
     , COUNT(DISTINCT IF(nwu.member_id IS NOT NULL AND faj.asset_in_date IS NOT NULL AND faj.asset_in_balance >= 10,
                         faj.member_id, NULL))                        AS effective_asset_withdraw_pnum
     , COUNT(DISTINCT IF(nwu.member_id IS NOT NULL AND faj.asset_in_date IS NOT NULL AND faj.asset_in_balance < 10,
                         faj.member_id, NULL))                        AS invalid_asset_withdraw_pnum
     , COUNT(DISTINCT IF(nwu.member_id IS NULL, faj.member_id, NULL)) AS wool_withdraw_pnum
     , COUNT(DISTINCT IF(nwu.member_id IS NOT NULL AND faj.asset_in_balance >= 10 AND faj.transfer_in_date IS NOT NULL,
                         faj.member_id, NULL))                        AS transfer_in_withdraw_pnum
FROM first_asset_jour faj
INNER JOIN asset_inf ai
ON faj.member_id = ai.member_id AND ai.current_net_balance <= 10 -- 当前资产<=10SAR
LEFT JOIN non_wool_user nwu
ON faj.member_id = nwu.member_id
INNER JOIN
( -- 所有有过交易的用户
    SELECT member_id
    FROM trade_detail
    GROUP BY member_id
) td
ON faj.member_id = td.member_id
WHERE faj.asset_out_date IS NOT NULL;

-- 大比例出金
DROP VIEW IF EXISTS excess_withdraw;

CREATE TEMPORARY VIEW excess_withdraw AS
SELECT COUNT(DISTINCT faj.member_id) AS excess_withdraw_pnum
FROM first_asset_jour faj
LEFT JOIN asset_inf ai
ON faj.member_id = ai.member_id
WHERE faj.curr_asset_out_balance / ai.current_net_balance >= 0.8;

-- 交易沉默数据
DROP VIEW IF EXISTS trade_silence;

CREATE TEMPORARY VIEW trade_silence AS
SELECT t.market
     , t.member_id
FROM non_wool_trade_detail t
INNER JOIN asset_inf ai
ON t.member_id = ai.member_id AND ai.current_net_balance > 10
GROUP BY t.market
       , t.member_id
HAVING SUM(entrust_cnt) >= 1
   AND SUM(IF(trade_date >= DATE_SUB('${end_date}', 29), entrust_cnt, 0)) = 0;

-- 资产分级
DROP VIEW IF EXISTS asset_grade;

CREATE TEMPORARY VIEW asset_grade AS
SELECT CASE
           WHEN ai.current_net_balance >= 1000000 THEN '>=100w'
           WHEN ai.current_net_balance >= 500000 THEN '100w>x>=50w'
           WHEN ai.current_net_balance >= 200000 THEN '50w>x>=20w'
           WHEN ai.current_net_balance >= 100000 THEN '20w>x>=10w'
           WHEN ai.current_net_balance >= 50000 THEN '10w>x>=5w'
           WHEN ai.current_net_balance >= 10000 THEN '5w>x>=1w'
           WHEN ai.current_net_balance >= 5000 THEN '1w>x>=5k'
           WHEN ai.current_net_balance >= 1000 THEN '5k>x>=1k'
           WHEN ai.current_net_balance >= 10 THEN '1k>x>=10'
           WHEN ai.current_net_balance > 0 THEN '10>x>0'
           WHEN ai.current_net_balance = 0 THEN '0'
           ELSE '<0' END AS asset_level
     , ai.member_id
FROM (
         SELECT member_id
              , SUM(current_net_balance * `if`(ai.money_type = 'SAR', 1, er.rate)) AS current_net_balance
         FROM sahm_dws.dws_sas_ast_client_asset_inf_di ai
         LEFT JOIN exchange_rate er
         ON ai.init_date = er.balance_log_date AND ai.money_type = er.origin_currency AND er.dest_currency = 'SAR'
         WHERE ds = '${end_date}'
         GROUP BY member_id
     ) ai
INNER JOIN
(
    SELECT member_id
    FROM sahm_dws.dws_sas_pub_user_first_data_df
    WHERE assets_in_date <= '${end_date}'
) uf
ON ai.member_id = uf.member_id;

-- 本周大户交易佣金数据
DROP VIEW IF EXISTS heavy_trading_date;

CREATE TEMPORARY VIEW heavy_trading_date AS
WITH trade_day_summary AS (
                              SELECT trade_date
                                   , exchange_type
                                   , member_id
                                   , SUM(fare0)   AS fare0
                                   , SUM(balance) AS balance_usd
                              FROM non_wool_trade_detail
                              WHERE trade_date BETWEEN '${start_date}' AND '${end_date}'
                              GROUP BY trade_date
                                     , exchange_type
                                     , member_id
                          )
SELECT a.exchange_type
     , SUM(fare0) AS fare0
FROM (
         SELECT exchange_type
              , member_id
              , fare0
         FROM trade_day_summary
     ) a
INNER JOIN ( -- 任一交易日,但市场交易金额>= 50w usd用户
               SELECT exchange_type, member_id
               FROM trade_day_summary
               WHERE balance_usd >= 500000
               GROUP BY exchange_type
                      , member_id
           ) b
ON a.exchange_type = b.exchange_type AND a.member_id = b.member_id
GROUP BY a.exchange_type;


-- 插入数据
INSERT OVERWRITE TABLE sahm_ads.ads_sa_email_ops_trade_week_data_wi PARTITION (ds = '${start_date}')
-- 交易收入
SELECT '交易收入'                     AS index_type
     , '沙股总收入'                   AS index_desc
     , FORMAT_NUMBER(total_income, 2) AS index_value
     , `current_timestamp`
FROM trade_income
WHERE exchange_type = 'SA'
UNION ALL
SELECT '交易收入'                          AS index_type
     , '沙股正股佣金'                      AS index_desc
     , FORMAT_NUMBER(trade_fare0_stock, 2) AS index_value
     , `current_timestamp`
FROM trade_income
WHERE exchange_type = 'SA'
UNION ALL
SELECT '交易收入'                AS index_type
     , '沙股融资利息'            AS index_desc
     , FORMAT_NUMBER(penalty, 2) AS index_value
     , `current_timestamp`
FROM trade_income
WHERE exchange_type = 'SA'
UNION ALL
SELECT '交易收入'                     AS index_type
     , '美股总收入'                   AS index_desc
     , FORMAT_NUMBER(total_income, 2) AS index_value
     , `current_timestamp`
FROM trade_income
WHERE exchange_type = 'P'
UNION ALL
SELECT '交易收入'                          AS index_type
     , '美股正股佣金'                      AS index_desc
     , FORMAT_NUMBER(trade_fare0_stock, 2) AS index_value
     , `current_timestamp`
FROM trade_income
WHERE exchange_type = 'P'
UNION ALL
SELECT '交易收入'                           AS index_type
     , '美股期权佣金'                       AS index_desc
     , FORMAT_NUMBER(trade_fare0_option, 2) AS index_value
     , `current_timestamp`
FROM trade_income
WHERE exchange_type = 'P'
UNION ALL
SELECT '交易收入'                AS index_type
     , '美股融资利息'            AS index_desc
     , FORMAT_NUMBER(penalty, 2) AS index_value
     , `current_timestamp`
FROM trade_income
WHERE exchange_type = 'P'
-- 佣金arpu值
UNION ALL
SELECT '佣金arpu'                       AS index_type
     , '历史佣金'                       AS index_desc
     , FORMAT_NUMBER(trade_fare0_td, 2) AS index_value
     , `current_timestamp`
FROM commission_arpu
UNION ALL
SELECT '佣金arpu'                       AS index_type
     , '当月新入资佣金'                 AS index_desc
     , FORMAT_NUMBER(trade_fare0_cm, 2) AS index_value
     , `current_timestamp`
FROM commission_arpu
UNION ALL
SELECT '佣金arpu'                 AS index_type
     , '历史入资用户数'           AS index_desc
     , FORMAT_NUMBER(COUNT(1), 0) AS index_value
     , `current_timestamp`
FROM sahm_dws.dws_sas_pub_user_first_data_df
WHERE assets_in_date <= '${end_date}'
UNION ALL
SELECT '佣金arpu'                 AS index_type
     , '当月新入资用户数'         AS index_desc
     , FORMAT_NUMBER(COUNT(1), 0) AS index_value
     , `current_timestamp`
FROM sahm_dws.dws_sas_pub_user_first_data_df
WHERE assets_in_date <= '${end_date}'
  AND SUBSTR(assets_in_date, 1, 7) = SUBSTR('${start_date}', 1, 7)
-- 交易用户数
UNION ALL
SELECT '当周交易人数'                              AS index_type
     , 'ALL'                                       AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM non_wool_trade_detail
WHERE trade_date BETWEEN '${start_date}' AND '${end_date}'
UNION ALL
SELECT '当周交易人数'                              AS index_type
     , market                                      AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM non_wool_trade_detail
WHERE trade_date BETWEEN '${start_date}' AND '${end_date}'
GROUP BY market
UNION ALL
SELECT '当周首交易人数'                            AS index_type
     , 'ALL'                                       AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM trade_data_non_wool_his
WHERE first_trade_date BETWEEN '${start_date}' AND '${end_date}'
UNION ALL
SELECT '当周首交易人数'                            AS index_type
     , market                                      AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM trade_data_non_wool_his
WHERE first_trade_date BETWEEN '${start_date}' AND '${end_date}'
GROUP BY market
UNION ALL
SELECT '历史交易人数'                              AS index_type
     , 'ALL'                                       AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM trade_data_non_wool_his
UNION ALL
SELECT '历史交易人数'                              AS index_type
     , market                                      AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM trade_data_non_wool_his
GROUP BY market
-- 出金流失
UNION ALL
SELECT '出金流失'                                  AS index_type
     , '当周首入资人数'                            AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM first_asset_jour
WHERE asset_in_date BETWEEN '${start_date}' AND '${end_date}'
UNION ALL
SELECT '出金流失'                                  AS index_type
     , '当周首转股人数'                            AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM first_asset_jour
WHERE transfer_in_date BETWEEN '${start_date}' AND '${end_date}'
UNION ALL
SELECT '出金流失'                                  AS index_type
     , '当周出资人数'                              AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM first_asset_jour
WHERE curr_asset_out = 1
UNION ALL
SELECT '出金流失'                                  AS index_type
     , '当周首出资人数'                            AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM first_asset_jour
WHERE asset_out_date BETWEEN '${start_date}' AND '${end_date}'
UNION ALL
SELECT '出金流失'                             AS index_type
     , '当周大比例出金人数'                   AS index_desc
     , FORMAT_NUMBER(excess_withdraw_pnum, 0) AS index_value
     , `current_timestamp`
FROM excess_withdraw
UNION ALL
SELECT '出金流失'                           AS index_type
     , '有交易历史出金流失人数'             AS index_desc
     , FORMAT_NUMBER(withdraw_loss_pnum, 0) AS index_value
     , `current_timestamp`
FROM withdraw_loss
UNION ALL
SELECT '出金流失'                                      AS index_type
     , '有交易有效资产出金流失人数'                    AS index_desc
     , FORMAT_NUMBER(effective_asset_withdraw_pnum, 0) AS index_value
     , `current_timestamp`
FROM withdraw_loss
UNION ALL
SELECT '出金流失'                                    AS index_type
     , '有交易无效资产出金流失人数'                  AS index_desc
     , FORMAT_NUMBER(invalid_asset_withdraw_pnum, 0) AS index_value
     , `current_timestamp`
FROM withdraw_loss
UNION ALL
SELECT '出金流失'                           AS index_type
     , '羊毛用户出金人数'                   AS index_desc
     , FORMAT_NUMBER(wool_withdraw_pnum, 0) AS index_value
     , `current_timestamp`
FROM withdraw_loss
UNION ALL
SELECT '出金流失'                                  AS index_type
     , '有交易转股用户出金人数'                    AS index_desc
     , FORMAT_NUMBER(transfer_in_withdraw_pnum, 0) AS index_value
     , `current_timestamp`
FROM withdraw_loss
-- 交易沉默
UNION ALL
SELECT '交易沉默人数'                              AS index_type
     , 'ALL'                                       AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM trade_silence
UNION ALL
SELECT '交易沉默人数'                              AS index_type
     , market                                      AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM trade_silence
GROUP BY market
-- 资产分级
UNION ALL
SELECT '有资产用户(SAR)'                           AS index_type
     , 'ALL'                                       AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM asset_grade
UNION ALL
SELECT '有资产用户(SAR)'                           AS index_type
     , asset_level                                 AS index_desc
     , FORMAT_NUMBER(COUNT(DISTINCT member_id), 0) AS index_value
     , `current_timestamp`
FROM asset_grade
GROUP BY asset_level
UNION ALL
SELECT '交易笔数'                         AS index_type
     , market                             AS index_desc
     , FORMAT_NUMBER(SUM(entrust_cnt), 0) AS index_value
     , `current_timestamp`
FROM non_wool_trade_detail
WHERE trade_date BETWEEN '${start_date}' AND '${end_date}'
GROUP BY market
UNION ALL
SELECT '交易笔数(佣金>$1.99)'             AS index_type
     , market                             AS index_desc
     , FORMAT_NUMBER(SUM(entrust_cnt), 0) AS index_value
     , `current_timestamp`
FROM (
         SELECT market
              , to_usd_rate * fare0 AS fare0
              , entrust_cnt
         FROM non_wool_trade_detail
         WHERE trade_date BETWEEN '${start_date}' AND '${end_date}'
     )
WHERE fare0 > 1.99
GROUP BY market
-- 大户期权收入
UNION ALL
SELECT '大户佣金收入(原币种)'               AS index_type
     , exchange_type                        AS index_desc
     , FORMAT_NUMBER(COALESCE(fare0, 0), 2) AS index_value
     , `current_timestamp`
FROM heavy_trading_date
;