-- # *************************************************************************************************
-- # Program Name          : ads_sa_data_client_income_data_member_di.sql
-- # Program Version       : V1.00
-- # Function Description  : ads Development Script
-- # Business Description  : sahm-No.27 report,Record the monthly penalty interest return to the user's customer interest return
-- # Parameter Description :
-- # Execution Frequency   ：DAY
-- # Author                : louzhu
-- # Create Date           : 2024-03-17
-- # Data Source
-- --------------dws:
-- sahm_dws.dws_sas_trd_client_trade_success_detail_di
-- sahm_dws.dws_sas_trd_client_fund_jour_di
-- sahm_dws.dws_sas_ast_client_penalty_inf_di
-- # Log                   :
-- #**************************************************************************************************


-- 上一个沙股交易日 shell中处理为start_date
SET hivevar:last_trade_date =${args}; -- 上一个交易日
SET hivevar:execution_date =${end_date};
-- 当前执行日期


-- 交易
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp_client_trade_inf;
CREATE TABLE tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp_client_trade_inf STORED AS PARQUET AS
SELECT ds                                                               AS init_date
     , trade_date
     , member_id
     , exchange_type
     , money_type
     -- 正股
     , SUM(CASE
               WHEN exchange_type = 'P' AND stock_type = 'STOCK'
                   THEN fare0
               WHEN exchange_type = 'SA' AND stock_type = 'STOCK'
                   THEN fare0
                   ELSE 0
           END)                                                         AS trade_fare0_stock
     , SUM(CASE
               WHEN exchange_type = 'P' AND stock_type = 'STOCK'
                   THEN ABS(clear_balance - balance) - fare0
               WHEN exchange_type = 'SA' AND stock_type = 'STOCK'
                   THEN ABS(clear_balance - balance) - fare0
                   ELSE 0
           END)                                                         AS trade_farex_stock
     -- 其他
     , SUM(CASE
               WHEN exchange_type = 'P' AND stock_type NOT IN ('STOCK', 'OPTION')
                   THEN fare0
               WHEN exchange_type = 'SA' AND stock_type <> 'STOCK'
                   THEN fare0
                   ELSE 0
           END)                                                         AS trade_fare0_der
     , SUM(CASE
               WHEN exchange_type = 'P' AND stock_type NOT IN ('STOCK', 'OPTION')
                   THEN ABS(clear_balance - balance) - fare0
               WHEN exchange_type = 'SA' AND stock_type <> 'STOCK'
                   THEN ABS(clear_balance - balance) - fare0
                   ELSE 0
           END)                                                         AS trade_farex_der
     -- 沙股无，美股-期权
     , SUM(IF(exchange_type = 'P' AND stock_type = 'OPTION', fare0, 0)) AS trade_fare0_other
     , SUM(IF(exchange_type = 'P' AND stock_type = 'OPTION',
              ABS(clear_balance - balance) - fare0, 0))                 AS trade_farex_other
     , SUM(IF(exchange_type = 'P' AND stock_type = 'OPTION',
              NVL(fare0, 0) + NVL(fare6, 0)
                  + NVL(fare1, 0) + NVL(fare2, 0) + NVL(fare4, 0) + NVL(fare5, 0) + NVL(farex, 0)
                  + NVL(fare8, 0),
              0))                                                       AS trade_fee_us_option
     , SUM(IF(exchange_type = 'P' AND stock_type != 'OPTION',
              NVL(fare0, 0) + NVL(fare6, 0)
                  + NVL(fare1, 0) + NVL(fare2, 0) + NVL(farex, 0)
                  + NVL(fare8, 0),
              0))                                                       AS trade_fee_us_stock
     , SUM(IF(exchange_type = 'SA',
              NVL(fare0, 0) + NVL(fare6, 0),
              0))                                                       AS trade_fee_sa
FROM sahm_dws.dws_sas_trd_client_trade_success_detail_di
WHERE ds IN ('${last_trade_date}', '${execution_date}')
  AND STATUS IN (1, 5)
GROUP BY ds, trade_date, member_id, exchange_type, money_type;

-- 融资
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp_client_margin_inf;
CREATE TABLE tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp_client_margin_inf STORED AS PARQUET AS
SELECT ds                                                                        AS init_date
     , ds                                                                        AS trade_date
     , 'SA'                                                                      AS exchange_type -- 沙股
     , member_id
     , money_type
     , SUM(IF(transfer_biz_type IN (514, 515), ABS(occur_balance), 0))           AS penalty       -- 沙股融资Free Margin收入
     , SUM(IF(transfer_biz_type IN (510, 511, 512, 513), ABS(occur_balance), 0)) AS short_penalty --  沙股融资Murabaha收入
FROM sahm_dws.dws_sas_trd_client_fund_jour_di
WHERE ds IN ('${last_trade_date}', '${execution_date}')
  AND transfer_biz_type IN (510, 511, 512, 513, 514, 515)
GROUP BY ds, member_id, money_type
UNION ALL
SELECT ds                                             AS init_date
     , ds                                             AS trade_date
     , 'P'                                            AS exchange_type
     , member_id
     , money_type
     , SUM(auto_penalty + adjust_penalty)             AS penalty       -- 融资利息
     , SUM(auto_short_penalty + adjust_short_penalty) AS short_penalty --  融券利息
FROM sahm_dws.dws_sas_ast_client_penalty_inf_di
WHERE ds IN ('${last_trade_date}', '${execution_date}')
  AND ((auto_penalty + adjust_penalty <> 0) OR (auto_short_penalty + adjust_short_penalty <> 0))
GROUP BY ds, member_id, money_type;

--  交易+融资
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp STORED AS PARQUET AS
SELECT NVL(ob.init_date, oc.init_date)                                                                               AS init_date
     , NVL(ob.trade_date, oc.trade_date)                                                                             AS trade_date
     , NVL(ob.member_id, oc.member_id)                                                                               AS member_id
     , NVL(ob.exchange_type, oc.exchange_type)                                                                       AS exchange_type
     , NVL(ob.money_type, oc.money_type)                                                                             AS money_type
     , NVL(ob.trade_fare0_stock, 0)                                                                                  AS trade_fare0_stock
     , NVL(ob.trade_farex_stock, 0)                                                                                  AS trade_farex_stock
     , NVL(ob.trade_fare0_der, 0)                                                                                    AS trade_fare0_der
     , NVL(ob.trade_farex_der, 0)                                                                                    AS trade_farex_der
     , NVL(ob.trade_fare0_other, 0)                                                                                  AS trade_fare0_other
     , NVL(ob.trade_farex_other, 0)                                                                                  AS trade_farex_other
     , 0                                                                                                             AS stock_transfer_net_fee   -- 本期先不需要
     , 0                                                                                                             AS stock_transfer_other_fee -- 本期先不需要
     , NVL(oc.penalty, 0)                                                                                            AS penalty
     , NVL(oc.short_penalty, 0)                                                                                      AS short_penalty
     , (NVL(ob.trade_fare0_stock, 0) + NVL(ob.trade_farex_stock, 0) + NVL(ob.trade_fare0_der, 0) + NVL(ob.trade_farex_der, 0) +
        NVL(ob.trade_fare0_other, 0) + NVL(ob.trade_farex_other, 0) + NVL(oc.penalty, 0) + NVL(oc.short_penalty, 0)) AS total_income
     , NVL(ob.trade_fee_us_stock, 0)                                                                                 AS total_income_act_us_stock
     , NVL(ob.trade_fee_us_option, 0)                                                                                AS total_income_act_us_option
     , (NVL(ob.trade_fee_sa, 0) + IF(oc.exchange_type = 'SA', NVL(oc.penalty, 0) + NVL(oc.short_penalty, 0), 0))     AS total_income_act_sa
     , 'system'                                                                                                      AS created_by
     , 'system'                                                                                                      AS updated_by
     , CURRENT_TIMESTAMP()                                                                                           AS created_time
     , CURRENT_TIMESTAMP()                                                                                           AS updated_time
     , NVL(ob.init_date, oc.init_date)                                                                               AS ds
FROM tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp_client_trade_inf ob
         FULL OUTER JOIN tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp_client_margin_inf oc
                         ON ob.init_date = oc.init_date
                             AND ob.trade_date = oc.trade_date
                             AND ob.member_id = oc.member_id
                             AND ob.exchange_type = oc.exchange_type
                             AND ob.money_type = oc.money_type;


INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_client_income_data_member_di PARTITION (ds)
SELECT init_date                   -- 数据日期
     , trade_date                  -- 交易日期
     , member_id                   -- 客户id
     , exchange_type               -- 市场
     , money_type                  -- 币种
     , trade_fare0_stock           -- 交易佣金-正股
     , trade_farex_stock           -- 交易其他代收费用-正股
     , trade_fare0_der             -- 交易佣金-非正股
     , trade_farex_der             -- 交易其他代收费用-非正股
     , trade_fare0_other           -- 交易佣金-其他
     , trade_farex_other           -- 交易其他代收费用-其他
     , stock_transfer_net_fee      -- 转股净收入
     , stock_transfer_other_fee    -- 转股代收费用
     , penalty                     -- 美股融资收入:沙股融资Free Margin收入
     , short_penalty               -- 美股融券收入:沙股融资Murabaha收入
     , total_income                -- 总收入
     , total_income_act_sa         -- 沙股实际总收入
     , total_income_act_us_stock   -- 美股正股股实际总收入
     , total_income_act_us_option  -- 美股期权股实际总收入
     , created_by                  -- 创建人
     , updated_by                  -- 更新人
     , created_time                -- 创建时间
     , updated_time                -- 更新时间
     , ds                          -- 分区日期
FROM tmp_sahm_ads.ads_sa_data_client_income_data_member_di_tmp;

