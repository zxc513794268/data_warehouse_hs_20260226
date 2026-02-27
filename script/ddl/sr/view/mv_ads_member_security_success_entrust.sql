DROP MATERIALIZED VIEW IF EXISTS sahm_ads.mv_ads_member_security_success_entrust;
CREATE MATERIALIZED VIEW sahm_ads.mv_ads_member_security_success_entrust
(
    `account_owner_id`                  COMMENT  "用户ID"
    ,`trade_date`                       COMMENT  '交易日'
    ,`rate`                             COMMENT  '沙比兑美元结算汇率(乘法)'
    ,`is_trade`                         COMMENT  '当日是否交易'
    ,`is_us_trade`                      COMMENT  '当日是否美股交易'
    ,`is_sa_trade`                      COMMENT  '当日是否沙股交易'
    ,`is_first_trade`                   COMMENT  '当日是否首交易'
    ,`is_us_first_trade`                COMMENT  '当日是否美股首交易'
    ,`is_sa_first_trade`                COMMENT  '当日是否沙股首交易'
    ,`trade_balance`                    COMMENT  '交易金额(美元)'
    ,`us_trade_balance`                 COMMENT  '美股交易金额(美元)'
    ,`sa_trade_balance`                 COMMENT  '沙股交易金额(沙币)'
    ,`first_trade_balance`              COMMENT  '首交易金额(美元)'
    ,`us_first_trade_balance`           COMMENT  '美股首交易金额(美元)'
    ,`sa_first_trade_balance`           COMMENT  '沙股首交易金额(沙币)'
) COMMENT "手动刷新Manual用户交易行为视图(数据保持离线T+1时效)"
DISTRIBUTED BY HASH(`trade_date`) BUCKETS 3 AS
WITH t_rate AS
(
    SELECT  balance_log_date
           ,cast(MAX(if(calculate_method = 1,1/rate,rate)) as decimal(32,9)) AS rate
    FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
    WHERE exchange_rate_type = 2
    AND origin_money_type = 32
    AND dest_money_type = 4
    GROUP BY  balance_log_date
), all_trade_data AS
(
    SELECT  account_owner_id
           ,cast(str_to_date(trade_date,'%Y%m%d') AS DATE) AS trade_date
           ,money_type
           ,TRANSACT_TIME
           ,id
           ,amount
           ,market
    FROM sahm_ods.ods_bss_js_all_security_success_entrust
    WHERE `type` <> 2
    AND `status` IN (1, 5)
    UNION ALL
    SELECT  account_owner_id
           ,str_to_date(trade_date,'%Y%m%d') AS trade_date
           ,money_type
           ,TRANSACT_TIME
           ,id
           ,amount
           ,2                                AS market
    FROM sahm_ods.ods_bss_js_us_security_success_entrust
    WHERE `status` IN (1, 5)
    AND (
        security_type<>8192
        or (
        security_type=8192
        and FLAG_BIT & (2+4+8) = 0
        )
    )
), trade_first AS
(
    SELECT  account_owner_id
           ,trade_date
           ,SUM(case WHEN rn = 1 THEN 1 else 0 end )                     AS is_first_trade
           ,SUM(case WHEN market = 2 AND rk = 1 THEN 1 else 0 end )      AS is_us_first_trade
           ,SUM(case WHEN market = 2 AND rk = 1 THEN amount else 0 end ) AS us_first_trade_balance
           ,SUM(case WHEN market = 8 AND rk = 1 THEN 1 else 0 end )      AS is_sa_first_trade
           ,SUM(case WHEN market = 8 AND rk = 1 THEN amount else 0 end ) AS sa_first_trade_balance
    FROM
    (
        SELECT  account_owner_id
               ,money_type
               ,trade_date
               ,market
               ,row_number() over(partition by account_owner_id ORDER BY TRANSACT_TIME,id asc)        AS rn
               ,row_number() over(partition by account_owner_id,market ORDER BY TRANSACT_TIME,id asc) AS rk
               ,amount
        FROM all_trade_data
    ) t
    GROUP BY  account_owner_id
             ,trade_date
)
SELECT  trade_all.account_owner_id
       ,trade_all.trade_date
       ,t_rate.rate
       ,trade_all.is_trade
       ,trade_all.is_us_trade
       ,trade_all.is_sa_trade
       ,IFNULL(trade_first.is_first_trade,0)                                                  AS is_first_trade
       ,IFNULL(trade_first.is_us_first_trade,0)                                               AS is_us_first_trade
       ,IFNULL(trade_first.is_sa_first_trade,0)                                               AS is_sa_first_trade
       ,cast(IFNULL(trade_all.us_trade_balance,0)+IFNULL(trade_all.sa_trade_balance*t_rate.rate,0)  as decimal(38,4))AS trade_balance
       ,trade_all.us_trade_balance
       ,trade_all.sa_trade_balance
       ,cast(CASE WHEN trade_first.is_first_trade = 1 AND trade_first.is_us_first_trade = 1 THEN IFNULL(us_first_trade_balance,0)
             WHEN trade_first.is_first_trade = 1 AND trade_first.is_sa_first_trade = 1 THEN IFNULL(trade_first.sa_first_trade_balance*t_rate.rate,0)
             ELSE 0 END as decimal(38,4)) AS first_trade_balance
       ,IFNULL(trade_first.us_first_trade_balance,0)                                          AS us_first_trade_balance
       ,IFNULL(trade_first.sa_first_trade_balance,0)                                          AS sa_first_trade_balance
FROM
(
    SELECT  account_owner_id
           ,trade_date
           ,1                                                AS is_trade
           ,MAX(case WHEN market = 2 THEN 1 else 0 end)      AS is_us_trade
           ,MAX(case WHEN market = 8 THEN 1 else 0 end)      AS is_sa_trade
           ,SUM(case WHEN market = 2 THEN amount else 0 end) AS us_trade_balance
           ,SUM(case WHEN market = 8 THEN amount else 0 end) AS sa_trade_balance
    FROM all_trade_data a
    GROUP BY  account_owner_id
             ,trade_date
) trade_all
LEFT JOIN trade_first
ON trade_all.account_owner_id = trade_first.account_owner_id AND trade_all.trade_date = trade_first.trade_date
LEFT JOIN t_rate
ON trade_all.trade_date = t_rate.balance_log_date
ORDER BY trade_all.account_owner_id, trade_all.trade_date