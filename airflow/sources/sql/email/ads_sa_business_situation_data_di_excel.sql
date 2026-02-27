--@author:   junpeng.quan
--@time:     2024/8/13 11:40
--@version:  1.0.0
--@desc:     沙特经营日报表视图
--@modify:

-- 经营日报表查询sql
SELECT a.init_date                                                   AS `日期`
     , a.cur_reg_pnum                                                AS `当日注册人数`
     , a.cur_open_pnum                                               AS `当日首开户人数`
     , a.cur_first_asset_in_pnum                                     AS `当日首入资人数`
     , FORMAT_NUMBER(cur_first_asset_in_balance, 2)                  AS `当日首入资总额(USD)`
     , a.cur_asset_in_pnum                                           AS `当日总入资人数`
     , FORMAT_NUMBER(cur_asset_in_balance, 2)                        AS `当日总入资总额(USD)`
     , FORMAT_NUMBER(COALESCE(b.commission, 0), 2)                   AS `当日佣金收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.us_margin_income, 0), 2)             AS `当日美股融资收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.sa_margin_income, 0), 2)             AS `当日沙股融资收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.income, 0), 2)                       AS `当日总收入`
     , FORMAT_NUMBER(COALESCE(b.total_fee - b.income, 0), 2)         AS `当日代割代缴收款(USD)`
     , FORMAT_NUMBER(COALESCE(b.total_fee, 0), 2)                    AS `当日总收款(USD)`
     , a.chrun_asset_out_pnum                                        AS `当日出资至10SAR以下人数`
     , FORMAT_NUMBER(churn_asset_out_balance, 2)                     AS `当日流失客户当日出资总额(USD)`
     , a.total_reg_pnum                                              AS `累计注册人数`
     , a.total_open_pnum                                             AS `累计开户人数`
     , a.total_asset_in_pnum                                         AS `累计入资人数`
     , FORMAT_NUMBER(total_asset_in_balance, 2)                      AS `累计入资金额(USD)`
     , a.total_asset_out_pnum                                        AS `总出资人数`
     , FORMAT_NUMBER(total_asset_out_balance, 2)                     AS `总出资总额(USD)`
     , a.effect_asset_pnum                                           AS `当前有效客户数(大于10SAR)`
     , FORMAT_NUMBER(effect_asset_balance, 2)                        AS `当前有效资产总额(USD)(大于10SAR)`
     , FORMAT_NUMBER(COALESCE(b.commisson_his, 0), 2)                AS `截至当前总佣金收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.income_his, 0), 2)                   AS `截至当前总收入(USD)`
     , FORMAT_NUMBER(COALESCE(b.total_fee_his - b.income_his, 0), 2) AS `截至当前总代收代付项目(USD)`
     , FORMAT_NUMBER(COALESCE(b.total_fee_his, 0), 2)                AS `截至当前总收款(包含所有代收项)`
     , FORMAT_NUMBER(COALESCE(b.income_contrib_his / a.total_asset_in_pnum, 0),
                     2)                                              AS `人均收入贡献(USD)((总佣金+美元融资总收入+沙元合约总收入)/总入资人数)`
FROM sahm_ads.ads_sa_email_business_situation_data_di a
LEFT JOIN
( -- 用户收入相关
    SELECT trade_date
         , commission
         , income
         , total_fee
         , us_margin_income
         , sa_margin_income
         , SUM(commission) OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS commisson_his
         , SUM(income) OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)     AS income_his
         , SUM(total_fee) OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)  AS total_fee_his
         , SUM(commission + us_margin_income + sa_margin_income)
               OVER (ORDER BY trade_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)             AS income_contrib_his
    FROM (
             SELECT t.trade_date
                  , COALESCE(SUM(commission * rate), 0)       AS commission
                  , COALESCE(SUM(income * rate), 0)           AS income
                  , COALESCE(SUM(total_fee * rate), 0)        AS total_fee
                  , COALESCE(SUM(us_margin_income * rate), 0) AS us_margin_income
                  , COALESCE(SUM(sa_margin_income * rate), 0) AS sa_margin_income
             FROM (
                      SELECT trade_date
                      FROM sahm_dim.dim_sa_pub_trade_date_df
                      WHERE trade_date BETWEEN '2023-10-05' AND '{{ ds }}'
                  ) t
             LEFT JOIN
             (
                 SELECT trade_date
                      , to_usd_rate                                        AS rate
                      , fare0                                              AS commission
                      , CASE
                            WHEN exchange_type = 'P'
                                THEN fare0 + fare1 + fare2 + fare4 + fare5 + farex + fare6 + fare8 + penalty + short_penalty
                            WHEN exchange_type = 'SA' THEN fare0 + fare6 + penalty + short_penalty
                            ELSE 0 END                                     AS income
                      , (total_fee + penalty + short_penalty)              AS total_fee
                      , IF(money_type = 'USD', penalty + short_penalty, 0) AS us_margin_income
                      , IF(money_type = 'SAR', penalty + short_penalty, 0) AS sa_margin_income
                 FROM sahm_ads.ads_sa_email_client_income_1d_data_di
                 WHERE ds <= DATE_FORMAT(DATE_ADD('{{ ds }}', 7), 'yyyy-MM-dd')
                   AND trade_date <= '{{ ds }}'
             ) ci
             ON t.trade_date = ci.trade_date
             GROUP BY t.trade_date
         ) cs
) b
ON a.init_date = b.trade_date
WHERE a.init_date <= '{{ ds }}'
ORDER BY a.init_date DESC
