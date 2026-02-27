--@author:   junpeng.quan
--@time:     2024/4/7 15:55
--@version:  1.0.0
--@desc:
--@modify:

-- 经营月报表邮件查询sql
SELECT init_month                                                    AS `月份`
     , cur_reg_pnum                                                  AS `当月注册人数`
     , cur_open_pnum                                                 AS `当月首开户人数`
     , cur_first_asset_in_pnum                                       AS `当月首入资人数`
     , FORMAT_NUMBER(cur_first_asset_in_balance, 2)                  AS `当月首入资总额(USD)`
     , cur_asset_in_pnum                                             AS `当月总入资人数`
     , FORMAT_NUMBER(cur_asset_in_balance, 2)                        AS `当月总入资总额(USD)`
     , FORMAT_NUMBER(COALESCE(b.commission, 0), 2)                   AS `当月佣金收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.us_margin_income, 0), 2)             AS `当月美股融资收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.sa_margin_income, 0), 2)             AS `当月沙股融资收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.income, 0), 2)                       AS `当月总收入`
     , FORMAT_NUMBER(COALESCE(b.total_fee - b.income, 0), 2)         AS `当月代割代缴收款(USD)`
     , FORMAT_NUMBER(COALESCE(b.total_fee, 0), 2)                    AS `当月总收款(USD)`
     , chrun_asset_out_pnum                                          AS `当月出资至10SAR以下人数`
     , FORMAT_NUMBER(churn_asset_out_balance, 2)                     AS `当月流失客户当月出资总额(USD)`
     , total_reg_pnum                                                AS `累计注册人数`
     , total_open_pnum                                               AS `累计开户人数`
     , total_asset_in_pnum                                           AS `累计入资人数`
     , FORMAT_NUMBER(total_asset_in_balance, 2)                      AS `累计入资金额(USD)`
     , total_asset_out_pnum                                          AS `总出资人数`
     , FORMAT_NUMBER(total_asset_out_balance, 2)                     AS `总出资总额(USD)`
     , effect_asset_pnum                                             AS `当前有效客户数(大于10SAR)`
     , FORMAT_NUMBER(effect_asset_balance, 2)                        AS `当前有效资产总额(USD)(大于10SAR)`
     , FORMAT_NUMBER(COALESCE(b.commisson_his, 0), 2)                AS `截至当前总佣金收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.income_his, 0), 2)                   AS `截至当前总收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.total_fee_his - b.income_his, 0), 2) AS `截至当前总代收代付项目(USD)`
     , FORMAT_NUMBER(COALESCE(b.total_fee_his, 0), 2)                AS `截至当前总收款(包含所有代收项)`
     , FORMAT_NUMBER(COALESCE(b.income_contrib_his / a.total_asset_in_pnum, 0),
                     2)                                              AS `人均收入贡献(USD)((总佣金+美元融资总收入+沙元合约总收入)/总入资人数)`
FROM sahm_ads.ads_sa_email_business_situation_data_mi a
LEFT JOIN
( -- 用户收入相关
    SELECT trade_month
         , commission
         , income
         , total_fee
         , us_margin_income
         , sa_margin_income
         , SUM(commission) OVER (ORDER BY trade_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS commisson_his
         , SUM(income) OVER (ORDER BY trade_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)     AS income_his
         , SUM(total_fee) OVER (ORDER BY trade_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)  AS total_fee_his
         , SUM(commission + us_margin_income + sa_margin_income)
               OVER (ORDER BY trade_month ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)             AS income_contrib_his
    FROM (
             SELECT t.trade_month
                  , SUM(commission * rate)       AS commission
                  , SUM(income * rate)           AS income
                  , SUM(total_fee * rate)        AS total_fee
                  , SUM(us_margin_income * rate) AS us_margin_income
                  , SUM(sa_margin_income * rate) AS sa_margin_income
             FROM (
                      SELECT SUBSTR(trade_date, 1, 7) AS trade_month
                      FROM sahm_dim.dim_sa_pub_trade_date_df
                      WHERE trade_date BETWEEN '2023-10-05' AND '{{ ds }}'
                      GROUP BY SUBSTR(trade_date, 1, 7)
                  ) t
             LEFT JOIN
             (
                 SELECT SUBSTR(trade_date, 1, 7)              AS trade_month
                      , to_usd_rate                           AS rate
                      , fare0                                 AS commission
                      , CASE
                            WHEN exchange_type = 'P'
                                THEN fare0 + fare1 + fare2 + fare4 + fare5 + farex + fare6 + fare8 + penalty + short_penalty
                            WHEN exchange_type = 'SA' THEN fare0 + fare6 + penalty + short_penalty
                            ELSE 0 END                        AS income
                      , (total_fee + penalty + short_penalty) AS total_fee
                      , IF(money_type = 'USD'
                     , penalty + short_penalty
                     , 0)                                     AS us_margin_income
                      , IF(money_type = 'SAR'
                     , penalty + short_penalty
                     , 0)                                     AS sa_margin_income
                 FROM sahm_ads.ads_sa_email_client_income_1d_data_di
                 WHERE ds <= DATE_FORMAT(DATE_ADD('{{ ds }}', 7), 'yyyy-MM-dd')
                   AND trade_date <= '{{ ds }}'
             ) ci
             ON t.trade_month = ci.trade_month
             GROUP BY t.trade_month
         ) cs
) b
ON a.init_month = b.trade_month
WHERE a.init_month <= SUBSTR('{{ ds }}', 1, 7)
ORDER BY a.init_month DESC