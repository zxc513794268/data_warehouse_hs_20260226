--@author:   junpeng.quan
--@time:     2024/7/28 15:29
--@version:  1.0.0
--@desc:     Sahm运营周报,邀友数据框架,需求链接:https://e5mgsch64p.feishu.cn/sheets/BvctsakQMhbt2stposgcIzl9nQe?sheet=n7GCQM
--@modify:   

-- 邀请人渗透率数据
INSERT OVERWRITE TABLE sahm_ads.ads_sa_email_op_mkt_inviter_penetration_his_wi PARTITION (ds)
SELECT tag
     , SUM(IF(reg_cnt > 0 OR open_cnt > 0 OR deposit_cnt > 0, 1, 0)) AS invite_num
     , SUM(reg_cnt)                                                  AS reg_cnt
     , SUM(open_cnt)                                                 AS open_cnt
     , SUM(deposit_cnt)                                              AS deposit_cnt
     , `current_timestamp`()                                         AS created_time
     , '${end_date}'                                                 AS ds
FROM (
         SELECT tc.tag
              , tc.member_id
              , SUM(IF(ARRAY_CONTAINS(td.invited_node_set, 1) AND te.reg_date IS NOT NULL, 1, 0)) AS reg_cnt
              , SUM(
                 CASE
                     WHEN ARRAY_CONTAINS(td.invited_node_set, 2) AND te.open_date IS NOT NULL THEN 1
                     WHEN ! ARRAY_CONTAINS(td.invited_node_set_all, 2) AND ARRAY_CONTAINS(td.invited_node_set, 1) AND
                          te.open_date IS NOT NULL THEN 1
                     ELSE 0 END
                )                                                                                 AS open_cnt
              , SUM(
                 CASE
                     WHEN ARRAY_CONTAINS(td.invited_node_set, 3) AND te.assets_in_date IS NOT NULL THEN 1
                     WHEN ! ARRAY_CONTAINS(td.invited_node_set_all, 3) AND ARRAY_CONTAINS(td.invited_node_set, 2) AND
                          te.assets_in_date IS NOT NULL THEN 1
                     WHEN ! ARRAY_CONTAINS(td.invited_node_set_all, 3) AND
                          ! ARRAY_CONTAINS(td.invited_node_set_all, 2) AND ARRAY_CONTAINS(td.invited_node_set, 1) AND
                          te.assets_in_date IS NOT NULL THEN 1
                     ELSE 0 END
                )                                                                                 AS deposit_cnt
         FROM (
                  SELECT ta.member_id
                       , CASE
                             WHEN tb.reg_date IS NOT NULL
                                 AND tb.open_date IS NULL THEN "reg"
                             WHEN tb.open_date IS NOT NULL
                                 AND tb.assets_in_date IS NULL THEN "open"
                             WHEN tb.assets_in_date IS NOT NULL THEN "assets"
                             ELSE "else"
                      END AS tag
                  FROM (
                           SELECT inviter_member_id AS member_id
                           FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
                           WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
                             AND deleted = 0
                           GROUP BY inviter_member_id
                       ) ta
                  LEFT JOIN sahm_dws.dws_sas_pub_user_first_data_df tb
                  ON ta.member_id = tb.member_id
              ) tc
         LEFT JOIN (
                       SELECT member_id
                            , inviter_member_id
                            , invited_node_set
                            , invited_node_set_all
                       FROM (
                                SELECT member_id
                                     , inviter_member_id
                                     , COLLECT_SET(invited_node) OVER (PARTITION BY member_id,
                                    inviter_member_id)                                         AS invited_node_set
                                     , COLLECT_SET(invited_node) OVER (PARTITION BY member_id) AS invited_node_set_all
                                FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
                                WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
                                  AND deleted = 0
                            ) t
                       GROUP BY member_id
                              , inviter_member_id
                              , invited_node_set
                              , invited_node_set_all
                   ) td
         ON
             tc.member_id = td.inviter_member_id
         LEFT JOIN sahm_dws.dws_sas_pub_user_first_data_df te
         ON
             td.member_id = te.member_id
         GROUP BY tc.tag
                , tc.member_id
     ) t
GROUP BY tag;


-- 周邀请数据
INSERT OVERWRITE TABLE sahm_ads.ads_sa_email_op_mkt_invited_wi PARTITION (ds)
SELECT SUM(IF(reg_cnt > 0 OR open_cnt > 0 OR assets_in_cnt > 0, 1, 0)) AS invit_num
     , SUM(reg_cnt)                                                    AS reg_cnt
     , SUM(open_cnt)                                                   AS open_cnt
     , SUM(assets_in_cnt)                                              AS assets_in_cnt
     , SUM(assets_valueable_cnt)                                       AS assets_valueable_cnt
     , `current_timestamp`()                                           AS created_time
     , '${end_date}'                                                   AS ds
FROM (
         SELECT Tb.inviter_member_id
              , SUM(IF(ARRAY_CONTAINS(Tb.invited_node_set, 1) AND Tc.reg_date >= '${start_date}' AND
                       Tc.reg_date <= '${end_date}', 1, 0)) AS reg_cnt
              , SUM(CASE
                        WHEN ARRAY_CONTAINS(Tb.invited_node_set, 2) AND Tc.open_date >= '${start_date}' AND
                             Tc.open_date <= '${end_date}' THEN 1
                        WHEN ! ARRAY_CONTAINS(Tb.invited_node_set_all, 2) AND ARRAY_CONTAINS(Tb.invited_node_set, 1) AND
                             Tc.open_date >= '${start_date}' AND Tc.open_date <= '${end_date}' THEN 1
                        ELSE 0 END)                         AS open_cnt
              , SUM(CASE
                        WHEN ARRAY_CONTAINS(Tb.invited_node_set, 3) AND Tc.assets_in_date >= '${start_date}' AND
                             Tc.assets_in_date <= '${end_date}' THEN 1
                        WHEN ! ARRAY_CONTAINS(Tb.invited_node_set_all, 3) AND ARRAY_CONTAINS(Tb.invited_node_set, 2) AND
                             Tc.assets_in_date >= '${start_date}' AND Tc.assets_in_date <= '${end_date}' THEN 1
                        WHEN ! ARRAY_CONTAINS(Tb.invited_node_set_all, 3) AND
                             ! ARRAY_CONTAINS(Tb.invited_node_set_all, 2) AND ARRAY_CONTAINS(Tb.invited_node_set, 1) AND
                             Tc.assets_in_date >= '${start_date}' AND Tc.assets_in_date <= '${end_date}' THEN 1
                        ELSE 0 END)                         AS assets_in_cnt
              , SUM(CASE
                        WHEN ARRAY_CONTAINS(Tb.invited_node_set, 3) AND Tc.assets_in_date >= '${start_date}' AND
                             Tc.assets_in_date <= '${end_date}' AND Td.actual_balance >= 4900 THEN 1
                        WHEN ! ARRAY_CONTAINS(Tb.invited_node_set_all, 3) AND ARRAY_CONTAINS(Tb.invited_node_set, 2) AND
                             Tc.assets_in_date >= '${start_date}' AND Tc.assets_in_date <= '${end_date}' AND
                             Td.actual_balance >= 4900 THEN 1
                        WHEN ! ARRAY_CONTAINS(Tb.invited_node_set_all, 3) AND
                             ! ARRAY_CONTAINS(Tb.invited_node_set_all, 2) AND ARRAY_CONTAINS(Tb.invited_node_set, 1) AND
                             Tc.assets_in_date >= '${start_date}' AND Tc.assets_in_date <= '${end_date}' AND
                             Td.actual_balance >= 4900 THEN 1
                        ELSE 0 END)                         AS assets_valueable_cnt
         FROM (
                  SELECT member_id
                       , inviter_member_id
                       , invited_node_set
                       , invited_node_set_all
                  FROM (
                           SELECT member_id
                                , inviter_member_id
                                , COLLECT_SET(invited_node)
                                              OVER (PARTITION BY member_id,inviter_member_id) AS invited_node_set
                                , COLLECT_SET(invited_node) OVER (PARTITION BY member_id)     AS invited_node_set_all
                           FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
                           WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
                             AND deleted = 0
                       ) T
                  GROUP BY member_id
                         , inviter_member_id
                         , invited_node_set
                         , invited_node_set_all
              ) Tb
         LEFT JOIN
         (
             SELECT member_id
                  , reg_date
                  , open_date
                  , assets_in_date
                  , assets_in_balance
                  , assets_out_date
                  , assets_out_balance_day
             FROM sahm_dws.dws_sas_pub_user_first_data_df
         ) Tc
         ON Tb.member_id = Tc.member_id
         LEFT JOIN
         (
             SELECT member_id
                  , SUM(CASE
                            WHEN money_type = 'USD' THEN 3.7557 * actual_balance
                            ELSE actual_balance END) AS actual_balance
             FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
             WHERE business_type IN (1, 3)
               AND ds = '${end_date}'
             GROUP BY member_id
         ) Td
         ON Tb.member_id = Td.member_id
         LEFT JOIN
         (
             SELECT member_id
                  , SUM(CASE
                            WHEN money_type = 'USD' THEN 3.7557 * actual_balance
                            ELSE actual_balance END) AS actual_balance
             FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
             WHERE business_type IN (2, 4)
               AND ds = '${end_date}'
             GROUP BY member_id
         ) Te
         ON Tb.member_id = Te.member_id
         GROUP BY Tb.inviter_member_id
     ) T;


-- 邀友(开业累计至今)
INSERT OVERWRITE TABLE sahm_ads.ads_sa_email_op_mkt_invited_his_wi PARTITION (ds)
SELECT SUM(IF(reg_cnt > 0 OR open_cnt > 0 OR assets_in_cnt > 0, 1, 0)) AS invit_num
     , SUM(reg_cnt)                                                    AS reg_cnt
     , SUM(open_cnt)                                                   AS open_cnt
     , SUM(assets_in_cnt)                                              AS assets_in_cnt
     , SUM(assets_valueable_cnt)                                       AS assets_valueable_cnt
     , SUM(assets_out_cnt)                                             AS assets_out_cnt
     , SUM(open_cnt) / SUM(reg_cnt)                                    AS open_turn_ratio
     , SUM(assets_in_cnt) / SUM(open_cnt)                              AS asset_trun_ratio
     , SUM(assets_valueable_cnt) / SUM(assets_in_cnt)                  AS asset_value_turn_ratio
     , SUM(assets_in_total) / SUM(assets_in_cnt)                       AS per_assets_in
     , SUM(assets_out_total) / SUM(assets_out_cnt)                     AS per_assets_out
     , `current_timestamp`()                                           AS created_time
     , '${end_date}'                                                   AS ds
FROM (
         SELECT tb.inviter_member_id
              , SUM(IF(ARRAY_CONTAINS(tb.invited_node_set, 1) AND tc.reg_date IS NOT NULL, 1, 0)) AS reg_cnt
              , SUM(
                 CASE
                     WHEN ARRAY_CONTAINS(tb.invited_node_set, 2) AND tc.open_date IS NOT NULL THEN 1
                     WHEN ! ARRAY_CONTAINS(tb.invited_node_set_all, 2) AND ARRAY_CONTAINS(tb.invited_node_set, 1) AND
                          tc.open_date IS NOT NULL THEN 1
                     ELSE 0 END
                )                                                                                 AS open_cnt
              , SUM(
                 CASE
                     WHEN ARRAY_CONTAINS(tb.invited_node_set, 3) AND tc.assets_in_date IS NOT NULL THEN 1
                     WHEN ! ARRAY_CONTAINS(tb.invited_node_set_all, 3) AND ARRAY_CONTAINS(tb.invited_node_set, 2) AND
                          tc.assets_in_date IS NOT NULL THEN 1
                     WHEN ! ARRAY_CONTAINS(tb.invited_node_set_all, 3) AND
                          ! ARRAY_CONTAINS(tb.invited_node_set_all, 2) AND ARRAY_CONTAINS(tb.invited_node_set, 1) AND
                          tc.assets_in_date IS NOT NULL THEN 1
                     ELSE 0 END
                )                                                                                 AS assets_in_cnt
              , SUM(
                 IF(ARRAY_CONTAINS(tb.invited_node_set_all, 1) AND tc.reg_date IS NOT NULL AND
                    te.actual_balance IS NOT NULL,
                    IF(ARRAY_CONTAINS(tb.invited_node_set, 1), 1, 0),
                    IF(ARRAY_CONTAINS(tb.invited_node_set_all, 2) AND tc.open_date IS NOT NULL AND
                       te.actual_balance IS NOT NULL,
                       IF(ARRAY_CONTAINS(tb.invited_node_set, 2), 1, 0),
                       IF(ARRAY_CONTAINS(tb.invited_node_set_all, 3) AND tc.assets_in_date IS NOT NULL AND
                          te.actual_balance IS NOT NULL,
                          IF(ARRAY_CONTAINS(tb.invited_node_set, 3), 1, 0), 0)))
                )                                                                                 AS assets_out_cnt
              , SUM(
                 CASE
                     WHEN ARRAY_CONTAINS(tb.invited_node_set, 3) AND tc.assets_in_date IS NOT NULL AND
                          td.actual_balance >= 4900 THEN 1
                     WHEN ! ARRAY_CONTAINS(tb.invited_node_set_all, 3) AND ARRAY_CONTAINS(tb.invited_node_set, 2) AND
                          tc.assets_in_date IS NOT NULL AND td.actual_balance >= 4900 THEN 1
                     WHEN ! ARRAY_CONTAINS(tb.invited_node_set_all, 3) AND
                          ! ARRAY_CONTAINS(tb.invited_node_set_all, 2) AND ARRAY_CONTAINS(tb.invited_node_set, 1) AND
                          tc.assets_in_date IS NOT NULL AND td.actual_balance >= 4900 THEN 1
                     ELSE 0 END
                )                                                                                 AS assets_valueable_cnt
              , SUM(
                 CASE
                     WHEN ARRAY_CONTAINS(tb.invited_node_set, 3) AND tc.assets_in_date IS NOT NULL
                         THEN td.actual_balance / 3.7557
                     WHEN ! ARRAY_CONTAINS(tb.invited_node_set_all, 3) AND ARRAY_CONTAINS(tb.invited_node_set, 2) AND
                          tc.assets_in_date IS NOT NULL THEN td.actual_balance / 3.7557
                     WHEN ! ARRAY_CONTAINS(tb.invited_node_set_all, 3) AND
                          ! ARRAY_CONTAINS(tb.invited_node_set_all, 2) AND ARRAY_CONTAINS(tb.invited_node_set, 1) AND
                          tc.assets_in_date IS NOT NULL THEN td.actual_balance / 3.7557
                     ELSE 0 END
                )                                                                                 AS assets_in_total
              , SUM(
                 IF(ARRAY_CONTAINS(tb.invited_node_set_all, 1) AND tc.reg_date IS NOT NULL,
                    IF(ARRAY_CONTAINS(tb.invited_node_set, 1), te.actual_balance / 3.7557, 0),
                    IF(ARRAY_CONTAINS(tb.invited_node_set_all, 2) AND tc.open_date IS NOT NULL,
                       IF(ARRAY_CONTAINS(tb.invited_node_set, 2), te.actual_balance / 3.7557, 0),
                       IF(ARRAY_CONTAINS(tb.invited_node_set_all, 3) AND tc.assets_in_date IS NOT NULL,
                          IF(ARRAY_CONTAINS(tb.invited_node_set, 3), te.actual_balance / 3.7557, 0), 0)))
                )                                                                                 AS assets_out_total
         FROM (
                  SELECT member_id
                       , inviter_member_id
                       , invited_node_set
                       , invited_node_set_all
                  FROM (
                           SELECT member_id
                                , inviter_member_id
                                , COLLECT_SET(invited_node) OVER (PARTITION BY member_id,
                               inviter_member_id)                                         AS invited_node_set
                                , COLLECT_SET(invited_node) OVER (PARTITION BY member_id) AS invited_node_set_all
                           FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
                           WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
                             AND deleted = 0
                       ) t
                  GROUP BY member_id
                         , inviter_member_id
                         , invited_node_set
                         , invited_node_set_all
              ) tb
         LEFT JOIN (
                       SELECT member_id
                            , reg_date
                            , open_date
                            , assets_in_date
                            , assets_in_balance
                            , assets_out_date
                            , assets_out_balance_day
                       FROM sahm_dws.dws_sas_pub_user_first_data_df
                   ) tc
         ON
             tb.member_id = tc.member_id
         LEFT JOIN
         (
             SELECT member_id
                  , SUM(CASE
                            WHEN money_type = 'USD' THEN 3.7557 * actual_balance
                            ELSE actual_balance END) AS actual_balance
             FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
             WHERE business_type IN (1, 3)
               AND ds = '${end_date}'
             GROUP BY member_id
         ) td
         ON
             tb.member_id = td.member_id
         LEFT JOIN
         (
             SELECT member_id
                  , SUM(CASE
                            WHEN money_type = 'USD' THEN 3.7557 * actual_balance
                            ELSE actual_balance END) AS actual_balance
             FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
             WHERE business_type IN (2, 4)
               AND ds = '${end_date}'
             GROUP BY member_id
         ) te
         ON
             tb.member_id = te.member_id
         GROUP BY tb.inviter_member_id
     ) t;


-- 赠股到账用户数据
CREATE TEMPORARY VIEW member_stock_coupon_arrived AS
SELECT mc.member_id
     , sc.stock_code
     , MIN(arrival_time) AS first_arrival_time -- 首次到账时间
FROM ( -- 赠股到账用户
         SELECT member_id
              , coupon_template_id
              , arrival_time
         FROM sahm_dwd.dwd_mkt_member_coupon_df
         WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
           AND status <> 0     -- 作废
           AND coupon_type = 3 -- 股票卡
           AND credited = 1 -- 到账
     ) mc
LEFT JOIN
(
    SELECT coupon_template_id
         , stock_code
    FROM sahm_dwd.dwd_mkt_stock_card_df
    WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
      AND deleted = 0 -- 未删除
) sc
GROUP BY mc.member_id
       , sc.stock_code;

-- 交易明细数据
CREATE TEMPORARY VIEW trade_success_detail AS
SELECT member_id
     , stock_code
     , entrust_bs
     , MIN(trade_date) AS first_trade_date -- 每只股票每个交易方向最早交易日期
FROM sahm_dws.dws_sas_trd_client_trade_success_detail_di
WHERE ds <= '${end_date}'
  AND status IN (1, 5)
GROUP BY member_id
       , stock_code
       , entrust_bs;


-- 羊毛用户
INSERT OVERWRITE TABLE sahm_ads.ads_sa_email_op_mkt_wool_user_his_wi PARTITION (ds)
SELECT t.member_id
     , IF(mi1.member_id IS NOT NULL, 1, 0)         AS invited_status -- 是否受邀人: 1- 是, 0-否
     , IF(mi2.inviter_member_id IS NOT NULL, 1, 0) AS inviter_status -- 是否邀请人: 1- 是, 0-否
     , mi2.invited_qualified_pnum                                    -- 邀请入金达标人数
     , mir.inviter_member_id                                         -- 用户最新邀请人
     , f.reg_date
     , f.open_date
     , f.assets_in_date
     , mitl.qualified_time                                           -- 入资达标时间
     , msf.first_arrival_time                                        -- 首次赠股到账时间
     , t.first_trade_date                                            -- 首次卖出赠股时间
     , `current_timestamp`()                       AS created_time
     , '${end_date}'                               AS ds
FROM (
         SELECT td1.member_id
              , MIN(first_trade_date) AS first_trade_date
         FROM trade_success_detail td1
         LEFT JOIN ( -- 非羊毛用户
                       SELECT td.member_id
                       FROM trade_success_detail td
                       LEFT JOIN member_stock_coupon_arrived mc
                       ON td.member_id = mc.member_id AND td.stock_code = mc.stock_code AND td.entrust_bs IN (2, 4)
                       WHERE mc.member_id IS NULL
                       GROUP BY td.member_id
                   ) nwu
         ON td1.member_id = nwu.member_id
         WHERE nwu.member_id IS NULL
         GROUP BY td1.member_id
     ) t
LEFT JOIN
(
    SELECT member_id
         , SUBSTR(MAX(occur_time), 1, 10) AS last_asset_in_date
    FROM sahm_dws.dws_sas_trd_client_asset_jour_inf_di
    WHERE ds = '${end_date}'
      AND business_type IN (1, 3)
    GROUP BY member_id
) aj
ON t.member_id = aj.member_id
INNER JOIN
(
    SELECT member_id
    FROM sahm_dws.dws_sas_ast_client_asset_inf_di
    WHERE ds = '${end_date}'
    GROUP BY member_id
    HAVING SUM(current_net_balance * IF(money_type = 'USD', 3.75, 1)) < 10
) ai
ON t.member_id = ai.member_id
LEFT JOIN
( -- 被邀人
    SELECT member_id
    FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
    WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
      AND deleted = 0 -- 未删除
    GROUP BY member_id
) mi1
ON t.member_id = mi1.member_id
LEFT JOIN
( -- 邀请人数据
    SELECT mi.inviter_member_id
         , COUNT(1) AS invited_qualified_pnum
    FROM (
             SELECT inviter_member_id
                  , member_id
             FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
             WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
               AND deleted = 0 -- 未删除
             GROUP BY inviter_member_id
                    , member_id
         ) mi
    LEFT JOIN (
                  SELECT member_id
                  FROM sahm_dwd.dwd_sa_mkt_member_invite_task_log_di
                  WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
                    AND status = 1    -- 有效
                    AND task_type = 3 -- 入资
                    AND qualified = 1 -- 达标
                  GROUP BY member_id
              ) mitl
    ON mi.member_id = mitl.member_id
    GROUP BY mi.inviter_member_id
) mi2
ON t.member_id = mi2.inviter_member_id
LEFT JOIN
( -- 邀请达标状态
    SELECT member_id
         , MIN(qualified_time) AS qualified_time
    FROM sahm_dwd.dwd_sa_mkt_member_invite_task_log_di
    WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
      AND status = 1    -- 有效
      AND task_type = 3 -- 入资
      AND qualified = 1 -- 达标
    GROUP BY member_id
) mitl
ON t.member_id = mitl.member_id
LEFT JOIN
( -- 该用户邀请人uid
    SELECT member_id
         , MAX_BY(inviter_member_id, created_time) AS inviter_member_id
    FROM (
             SELECT member_id
                  , CONCAT('member_id:', inviter_member_id) AS inviter_member_id
                  , created_time
             FROM sahm_dwd.dwd_sa_mkt_member_invitation_df
             WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
               AND deleted = 0 -- 有效
             UNION ALL
             SELECT member_id
                  , CONCAT('channel:', code_channel) AS inviter_member_id
                  , created_time
             FROM sahm_dwd.dwd_sa_mkt_member_invited_record_df
             WHERE SUBSTR(created_time, 1, 10) <= '${end_date}'
               AND deleted = 0 -- 有效
         )
    GROUP BY member_id

) mir
ON t.member_id = mir.member_id
LEFT JOIN
( -- 受邀人首次行为数据
    SELECT member_id
         , reg_date
         , open_date
         , assets_in_date
    FROM sahm_dws.dws_sas_pub_user_first_data_df

) f
ON t.member_id = f.member_id
LEFT JOIN (
              SELECT member_id
                   , MIN(first_arrival_time) AS first_arrival_time
              FROM member_stock_coupon_arrived
              GROUP BY member_id
          ) msf
ON t.member_id = msf.member_id
WHERE aj.member_id IS NULL
   OR aj.last_asset_in_date < t.first_trade_date;