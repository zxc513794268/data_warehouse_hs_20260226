/*
@author:   junpeng.quan
@time:     2025/7/25 17:47
@version:  1.0.0
@desc:     沙特data-卡券消耗查询工具
上游表依赖:
dim_sa_pub_settle_exchange_rate_df
dwd_mkt_member_coupon_df
dwd_mkt_coupon_template_df
dwd_sa_mkt_coupon_field_i18n_df
dwd_mkt_mission_set_df
dws_sas_trd_client_trade_success_detail_di
dwd_sa_mkt_order_rebate_record_df
dws_sas_trd_client_success_entrust_di
dws_sas_pub_user_first_data_df
 */

-- 账面汇率
DROP VIEW IF EXISTS exchange_rate;

CREATE TEMPORARY VIEW exchange_rate AS
SELECT balance_log_date
     , origin_currency
     , rate
FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
WHERE balance_log_date <= '${exec_date}'
  AND data_status = 1        -- 有效数据
  AND exchange_rate_type = 2 -- 账面汇率
  AND calculate_method = 0   -- 乘法
  AND dest_currency = 'USD';

-- 用户卡券明细数据
DROP VIEW IF EXISTS member_coupon_detail;

CREATE TEMPORARY VIEW member_coupon_detail AS
SELECT mc.id
     , mc.exchange_type
     , mc.member_id
     , mc.hs_no
     , mc.coupon_template_id
     , mc.market_type
     , mc.coupon_type
     , mc.effective_way
     , mc.status
     , mc.begin_time
     , mc.end_time
     , mc.activated
     , mc.activated_time
     , mc.delay_days
     , mc.source_type
     , mc.source_id
     , mc.activity_id
     , mc.mission_set_id
     , mc.mission_set_expired
     , mc.exchanged_time
     , mc.credited
     , mc.arrival_time
     , mc.remark
     , mc.exchange_stock_code
     , i.field_value   AS coupon_template_name
     , ms.name         AS mission_set_name
     , mc.created_time AS ori_created_time
     , mc.updated_time AS ori_updated_time
FROM (
         SELECT id
              , exchange_type
              , member_id
              , hs_no
              , coupon_template_id
              , market_type
              , coupon_type
              , effective_way
              , status
              , begin_time
              , end_time
              , activated
              , activated_time
              , delay_days
              , source_type
              , source_id
              , activity_id
              , mission_set_id
              , mission_set_expired
              , exchanged_time
              , credited
              , arrival_time
              , remark
              , exchange_stock_code
              , created_time
              , updated_time
         FROM sahm_dwd.dwd_mkt_member_coupon_df
         WHERE (SUBSTR(updated_time, 1, 10) = '${exec_date}'
             OR SUBSTR(created_time, 1, 10) = '${exec_date}'
             OR SUBSTR(exchanged_time, 1, 10) BETWEEN '${pre_biz_date_30d}' AND '${exec_date}')
           AND status <> 0
     ) mc
LEFT JOIN
( -- 卡卷信息
    SELECT id
         , name_i18n
    FROM sahm_dwd.dwd_mkt_coupon_template_df
    WHERE deleted = 0
) ct
ON mc.coupon_template_id = ct.id
LEFT JOIN
(
    SELECT biz_id
         , field_code
         , field_value
    FROM sahm_dwd.dwd_sa_mkt_coupon_field_i18n_df
    WHERE deleted = 0
      AND locale = 'en-US'
) i
ON ct.id = i.biz_id AND ct.name_i18n = i.field_code
LEFT JOIN
( -- 任务集信息
    SELECT id
         , name
    FROM sahm_dwd.dwd_mkt_mission_set_df
    WHERE is_deleted = 0
) ms
ON mc.mission_set_id = ms.id;

-- 近30天内的交易数据，包含费用项
DROP VIEW IF EXISTS trade_data_30d;

CREATE TEMPORARY VIEW trade_data_30d AS
SELECT t.balance_log_date
     , t.sequence_no
     , t.exchange_type
     , t.balance * `if`(t.money_type = 'USD', 1, r.rate)                        AS balance
     , ABS(t.clear_balance - t.balance) * `if`(t.money_type = 'USD', 1, r.rate) AS income
     , t.fare0 * `if`(t.money_type = 'USD', 1, r.rate)                          AS commission
FROM sahm_dws.dws_sas_trd_client_trade_success_detail_di t
LEFT JOIN exchange_rate r
ON t.balance_log_date = r.balance_log_date AND t.money_type = r.origin_currency
WHERE t.ds BETWEEN '${pre_biz_date_30d}' AND '${exec_date}'
  AND t.status IN (1, 5)
  AND ((t.flag_bit & (2 + 4 + 8) = 0 AND t.security_type = 8192) OR t.security_type <> 8192);

CACHE TABLE trade_data_30d;

-- 成交委托明细表，可精确按照时间关联
DROP VIEW IF EXISTS client_success_entrust;

CREATE TEMPORARY VIEW client_success_entrust AS
SELECT member_id
     , order_id
     , trade_view_id
     , exchange_type
     , transact_time
FROM sahm_dws.dws_sas_trd_client_success_entrust_di
WHERE ds BETWEEN '${pre_biz_date_30d}' AND '${exec_date}'
  AND status IN (1, 5)
GROUP BY member_id
       , order_id
       , trade_view_id
       , exchange_type
       , transact_time;

CACHE TABLE client_success_entrust;

-- 返佣卡、交易现金券对应的准确的交易数据（卡券使用记录可以和交易数据准确对应起来）
DROP VIEW IF EXISTS rebate_commission_data;

CREATE TEMPORARY VIEW rebate_commission_data AS
SELECT r.member_coupon_id
     , IF(e.order_id IS NOT NULL, r.trade_date, NULL) AS trade_date
     , t.sequence_no                                  AS first_sequence_no
     , t.balance                                      AS first_trade_balance
     , t.income                                       AS first_trade_income
     , t.commission                                   AS first_trade_commission
FROM (
         --               返佣卡使用生效的最早一个订单
         SELECT member_coupon_id
              , MIN_BY(trade_order_id, id)            AS trade_order_id
              , MIN_BY(exchange_type, id)             AS exchange_type
              , MIN_BY(SUBSTR(trade_date, 1, 10), id) AS trade_date
         FROM sahm_dwd.dwd_sa_mkt_order_rebate_record_df
         WHERE status = 4 -- 返佣成功
         GROUP BY member_coupon_id
     ) r
LEFT JOIN (
              --     订单id与合单id关系, 取订单对应的最新一条合单记录即可
              SELECT order_id
                   , MIN_BY(trade_view_id, SUBSTR(transact_time, 1, 19)) AS trade_view_id
                   , MIN_BY(exchange_type, SUBSTR(transact_time, 1, 19)) AS exchange_type
              FROM client_success_entrust
              GROUP BY order_id
          ) e
ON r.trade_order_id = e.order_id AND r.exchange_type = e.exchange_type
LEFT JOIN trade_data_30d t -- 返佣卡可以明确到对应的收费项
ON e.trade_view_id = t.sequence_no;


-- 卡券使用后的首次交易数据
DROP VIEW IF EXISTS facilitate_trade_data;

CREATE TEMPORARY VIEW facilitate_trade_data AS
SELECT m.member_coupon_id
     , m.exchanged_date
     , DATE_FORMAT(DATE_ADD(m.exchanged_date, 30), 'yyyy-MM-dd') AS exchanged_date_30d
     , DATE_FORMAT(DATE_ADD(m.exchanged_date, 7), 'yyyy-MM-dd')  AS exchanged_date_7d
     , MIN_BY(m.trade_view_id, m.transact_time)                  AS first_sequence_no_30d
     , SUBSTR(MIN(m.transact_time), 1, 10)                       AS first_trade_date_30d
     , MIN_BY(t.balance, m.transact_time)                        AS first_trade_balance_30d
     , MIN_BY(t.income, m.transact_time)                         AS first_trade_income_30d
     , MIN_BY(t.commission, m.transact_time)                     AS first_trade_commission_30d
     , SUM(t.balance)                                            AS facilitate_trade_balance_30d
     , SUM(t.income)                                             AS facilitate_trade_income_30d
     , SUM(t.commission)                                         AS facilitate_trade_commission_30d
FROM (
         SELECT id                                  AS member_coupon_id
              , SUBSTR(exchanged_time, 1, 10)       AS exchanged_date
              , trade_view_id
              , SUBSTR(MIN(e.transact_time), 1, 19) AS transact_time
         FROM member_coupon_detail m
         LEFT JOIN client_success_entrust e
         ON m.member_id = e.member_id AND SUBSTR(e.transact_time, 1, 19) BETWEEN SUBSTR(m.exchanged_time, 1, 19)
             AND SUBSTR(m.exchanged_time + INTERVAL 30 DAY, 1, 19)
         WHERE SUBSTR(exchanged_time, 1, 10) BETWEEN '${pre_biz_date_30d}' AND '${exec_date}'
         GROUP BY id
                , SUBSTR(exchanged_time, 1, 10)
                , trade_view_id
     ) m
LEFT JOIN trade_data_30d t
ON m.trade_view_id = t.sequence_no
GROUP BY m.member_coupon_id
       , m.exchanged_date
       , DATE_FORMAT(DATE_ADD(m.exchanged_date, 7), 'yyyy-MM-dd')
       , DATE_FORMAT(DATE_ADD(m.exchanged_date, 30), 'yyyy-MM-dd');

-- 插入数据
INSERT OVERWRITE TABLE sahm_ads.ads_sa_data_mkt_coupon_usage_detail_di PARTITION (ds)
SELECT SUBSTR(mc.ori_created_time, 1, 10)              AS init_date
     , mc.id
     , mc.exchange_type
     , mc.member_id
     , mc.hs_no
     , mc.coupon_template_id
     , mc.market_type
     , mc.coupon_type
     , mc.effective_way
     , mc.status
     , mc.begin_time
     , mc.end_time
     , mc.activated
     , mc.activated_time
     , mc.delay_days
     , mc.source_type
     , mc.source_id
     , mc.activity_id
     , mc.mission_set_id
     , mc.mission_set_expired
     , mc.exchanged_time
     , mc.credited
     , mc.arrival_time
     , mc.remark
     , mc.exchange_stock_code
     , mc.coupon_template_name
     , mc.mission_set_name
     , mc.ori_created_time
     , mc.ori_updated_time
     , CASE
           WHEN mc.coupon_type IN (5, 7) AND r.first_sequence_no = f.first_trade_sequence_no THEN 1
           WHEN mc.coupon_type NOT IN (5, 7) AND ft.first_sequence_no_30d = f.first_trade_sequence_no AND
                ft.first_trade_date_30d BETWEEN ft.exchanged_date AND exchanged_date_7d      THEN 1
           ELSE 0
    END                                                AS first_facilitate_trade_status
     , CASE
           WHEN mc.coupon_type IN (5, 7) AND r.first_sequence_no = f.first_trade_sequence_no THEN r.first_trade_balance
           WHEN mc.coupon_type NOT IN (5, 7) AND ft.first_sequence_no_30d = f.first_trade_sequence_no AND
                ft.first_trade_date_30d BETWEEN ft.exchanged_date AND exchanged_date_7d
                                                                                             THEN ft.first_trade_balance_30d
           ELSE 0
    END                                                AS first_facilitate_trade_balance
     , CASE
           WHEN mc.coupon_type IN (5, 7) AND r.first_sequence_no = f.first_trade_sequence_no THEN r.first_trade_income
           WHEN mc.coupon_type NOT IN (5, 7) AND ft.first_sequence_no_30d = f.first_trade_sequence_no AND
                ft.first_trade_date_30d BETWEEN ft.exchanged_date AND exchanged_date_7d
                                                                                             THEN ft.first_trade_income_30d
           ELSE 0
    END                                                AS first_facilitate_trade_income
     , CASE
           WHEN mc.coupon_type IN (5, 7) AND r.first_sequence_no = f.first_trade_sequence_no
               THEN r.first_trade_commission
           WHEN mc.coupon_type NOT IN (5, 7) AND ft.first_sequence_no_30d = f.first_trade_sequence_no AND
                ft.first_trade_date_30d BETWEEN ft.exchanged_date AND exchanged_date_7d
               THEN ft.first_trade_commission_30d
           ELSE 0
    END                                                AS first_facilitate_trade_commission
     , CASE
           WHEN mc.coupon_type IN (5, 7) AND r.trade_date BETWEEN ft.exchanged_date AND ft.exchanged_date_7d THEN 1
           WHEN mc.coupon_type NOT IN (5, 7) AND
                ft.first_trade_date_30d BETWEEN ft.exchanged_date AND ft.exchanged_date_7d                   THEN 1
           ELSE 0 END                                  AS facilitate_trade_status
     , CASE
           WHEN mc.coupon_type IN (5, 7) AND r.trade_date BETWEEN ft.exchanged_date AND ft.exchanged_date_7d
               THEN r.first_trade_balance
           WHEN mc.coupon_type NOT IN (5, 7) AND
                ft.first_trade_date_30d BETWEEN ft.exchanged_date AND ft.exchanged_date_7d
               THEN ft.first_trade_balance_30d
           ELSE 0 END                                  AS facilitate_trade_balance
     , CASE
           WHEN mc.coupon_type IN (5, 7) AND r.trade_date BETWEEN ft.exchanged_date AND ft.exchanged_date_7d
               THEN r.first_trade_income
           WHEN mc.coupon_type NOT IN (5, 7) AND
                ft.first_trade_date_30d BETWEEN ft.exchanged_date AND ft.exchanged_date_7d
               THEN ft.first_trade_income_30d
           ELSE 0 END                                  AS facilitate_trade_income
     , CASE
           WHEN mc.coupon_type IN (5, 7) AND r.trade_date BETWEEN ft.exchanged_date AND ft.exchanged_date_7d
               THEN r.first_trade_commission
           WHEN mc.coupon_type NOT IN (5, 7) AND
                ft.first_trade_date_30d BETWEEN ft.exchanged_date AND ft.exchanged_date_30d
               THEN ft.first_trade_commission_30d
           ELSE 0 END                                  AS facilitate_trade_commission
     , COALESCE(ft.facilitate_trade_balance_30d, 0)    AS facilitate_trade_balance_30d
     , COALESCE(ft.facilitate_trade_income_30d, 0)     AS facilitate_trade_income_30d
     , COALESCE(ft.facilitate_trade_commission_30d, 0) AS facilitate_trade_commission_30d
     , `current_timestamp`()                           AS created_time
     , '${exec_date}'                                  AS ds
FROM member_coupon_detail mc
LEFT JOIN facilitate_trade_data ft
ON mc.id = ft.member_coupon_id
LEFT JOIN rebate_commission_data r
ON ft.member_coupon_id = r.member_coupon_id
LEFT JOIN ( -- 是否首笔交易
              SELECT member_id
                   , first_sequence_no AS first_trade_sequence_no
              FROM sahm_dws.dws_sas_pub_user_first_data_df
              WHERE first_sequence_no IS NOT NULL
          ) f
ON mc.member_id = f.member_id;