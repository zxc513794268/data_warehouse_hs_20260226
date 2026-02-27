/*
@author:   junpeng.quan
@time:     2025/3/14 18:04
@version:  1.0.0
@desc:     sahm用户标签体系建设-营销主题数据
@modify:
dws_sas_pub_user_first_data_df
dwd_sa_mkt_member_invitation_df
dwd_sa_mkt_member_invite_task_log_di
dwd_mkt_member_coupon_df
dwd_sa_mkt_call_task_item_info_df
dwd_sa_trd_mall_order_df
dwd_sa_trd_mall_member_sub_df
dwd_sas_agt_member_hq_permission_df
dwd_sas_trd_member_hq_permission_log_di
*/

-- 用户首次行为数据
DROP VIEW IF EXISTS tmp_user_first_data;

CREATE TEMPORARY VIEW tmp_user_first_data AS
SELECT member_id
     , hs_no
     , client_id
     , account_owner_id
     , DATE_FORMAT(assets_in_time, 'yyyy-MM-dd HH:mm:ss') AS assets_in_time
     , account_date_us
     , account_date_sa
FROM sahm_dws.dws_sas_pub_user_first_data_df;


-- 邀请人相关数据
DROP VIEW IF EXISTS tmp_inviter_data;

CREATE TEMPORARY VIEW tmp_inviter_data AS
SELECT mic.inviter_member_id
     , MAX(IF(mic.invited_node = 1, 1, 0))                                 AS is_invite_signup
     , MAX(IF(mic.invited_node = 2, 1, 0))                                 AS is_invite_account_opening
     , MAX(IF(mic.invited_node = 3, 1, 0))                                 AS is_invite_deposit
     , COUNT(DISTINCT mic.member_id)                                       AS total_number_of_invitees
     , COUNT(DISTINCT IF(mic.invited_node = 1, mic.member_id, NULL))       AS total_number_of_invited_signups
     , COUNT(DISTINCT IF(mic.invited_node = 2, mic.member_id, NULL))       AS total_number_of_invited_account_openings
     , COUNT(DISTINCT IF(mic.invited_node = 3, mic.member_id, NULL))       AS total_number_of_invited_deposits
     , COUNT(DISTINCT IF(mitl.member_id IS NOT NULL, mic.member_id, NULL)) AS total_number_of_invited_deposits_standard -- 入资达标人数
     , COUNT(DISTINCT IF(mic.invited_node = 2 AND uft.account_date_us <= '${execution_date}', mic.member_id,
                         NULL))                                            AS total_invite_us_stock_account_openings    -- 邀请美股开户人数
     , COUNT(DISTINCT IF(mic.invited_node = 2 AND uft.account_date_sa <= '${execution_date}', mic.member_id,
                         NULL))                                            AS total_invite_saudi_stock_account_openings -- 邀请沙股开户人数
FROM sahm_dwd.dwd_sa_mkt_member_invitation_df mic
LEFT JOIN tmp_user_first_data uft
ON mic.member_id = uft.member_id
LEFT JOIN ( -- 入资达标用户
              SELECT member_id
              FROM sahm_dwd.dwd_sa_mkt_member_invite_task_log_di
              WHERE ds = '${execution_date}'
                AND status = 1           --有效
                AND member_role_type = 2 -- 受邀人
                AND task_type = 3        -- 转入资产
                AND qualified = 1        -- 达标
              GROUP BY member_id
          ) mitl
ON mic.member_id = mitl.member_id AND mic.invited_node = 3 -- 入金节点
WHERE SUBSTR(mic.created_time, 1, 10) <= '${execution_date}'
  AND mic.deleted = 0 -- 有效数据
GROUP BY inviter_member_id;


-- 受邀人相关数据
DROP VIEW IF EXISTS tmp_invitee_data;

CREATE TEMPORARY VIEW tmp_invitee_data AS
SELECT mi.member_id
     , MAX(IF(mi.invited_node = 1, 1, 0))                                 AS is_invited_signup            -- 受邀注册
     , MIN(IF(mi.invited_node = 1, SUBSTR(mi.created_time, 1, 10), NULL)) AS invited_signup_time          -- 受邀注册时间
     , MAX(IF(mi.invited_node = 2, 1, 0))                                 AS is_invited_account_opening   -- 受邀开户
     , MIN(IF(mi.invited_node = 2, SUBSTR(mi.created_time, 1, 10), NULL)) AS invited_account_opening_time -- 受邀开户时间
     , MAX(IF(mi.invited_node = 3, 1, 0))                                 AS is_invited_deposit           -- 受邀入金
     , MIN(IF(mi.invited_node = 3, SUBSTR(created_time, 1, 10), NULL))    AS invited_deposit_time         -- 受邀入金时间
     , MAX(`if`(mi.invited_node = 1, mi.inviter_member_id, NULL))         AS signup_inviter_id            -- 受邀注册的邀请人id
     , MAX(`if`(mi.invited_node = 2, mi.inviter_member_id, NULL))         AS acct_opening_inviter_id      -- 受邀开户的邀请人id
     , MAX(`if`(mi.invited_node = 3, mi.inviter_member_id, NULL))         AS deposit_inviter_id           -- 受邀入资的邀请人id
FROM sahm_dwd.dwd_sa_mkt_member_invitation_df mi
WHERE SUBSTR(mi.created_time, 1, 10) <= '${execution_date}'
  AND mi.deleted = 0
GROUP BY mi.member_id;


-- 卡卷相关数据
DROP VIEW IF EXISTS tmp_coupon_data;

CREATE TEMPORARY VIEW tmp_coupon_data AS
SELECT member_id
     , MAX(IF(coupon_type = 3, 1, 0))                                AS is_stock_card_issued
     , SUM(IF(coupon_type = 3, 1, 0))                                AS number_of_stock_cards_issued
     , SUM(IF(coupon_type = 3 AND activated_time IS NOT NULL, 1, 0)) AS number_of_stock_cards_activated
     , SUM(IF(coupon_type = 3 AND exchanged_time IS NOT NULL, 1, 0)) AS number_of_stock_cards_redeemed
     , SUM(IF(coupon_type = 3 AND DATE_FORMAT(end_time, 'yyyy-MM-dd') < '${execution_date}', 1,
              0))                                                    AS number_of_stock_cards_expired
     , MAX(IF(coupon_type = 2, 1, 0))                                AS is_market_quotation_card_issued
     , SUM(IF(coupon_type = 2, 1, 0))                                AS number_of_market_quotation_cards_issued
     , SUM(IF(coupon_type = 2 AND activated_time IS NOT NULL, 1, 0)) AS number_of_market_quotation_cards_activated
     , SUM(IF(coupon_type = 2 AND exchanged_time IS NOT NULL, 1, 0)) AS number_of_market_quotation_cards_redeemed
     , SUM(IF(coupon_type = 2 AND DATE_FORMAT(end_time, 'yyyy-MM-dd') < '${execution_date}', 1,
              0))                                                    AS number_of_market_quotation_cards_expired
     , MAX(IF(coupon_type = 1, 1, 0))                                AS is_commission_card_issued
     , SUM(IF(coupon_type = 1, 1, 0))                                AS number_of_commission_cards_issued
     , SUM(IF(coupon_type = 1 AND activated_time IS NOT NULL, 1, 0)) AS number_of_commission_cards_activated
     , SUM(IF(coupon_type = 1 AND exchanged_time IS NOT NULL, 1, 0)) AS number_of_commission_cards_redeemed
     , SUM(IF(coupon_type = 1 AND DATE_FORMAT(end_time, 'yyyy-MM-dd') < '${execution_date}', 1,
              0))                                                    AS number_of_commission_cards_expired
     , CONCAT_WS(',', TRANSFORM(ARRAY_SORT(COLLECT_SET(`if`(status = 1, coupon_template_id, NULL))),
                                x -> CONCAT('(', x, ')')))           AS hasnt_redeemed_coupon_list
     , CONCAT_WS(',', TRANSFORM(ARRAY_SORT(COLLECT_SET(`if`(status = 2, coupon_template_id, NULL))),
                                x -> CONCAT('(', x, ')')))           AS is_redeeming_coupon_list
     , CONCAT_WS(',', TRANSFORM(ARRAY_SORT(COLLECT_SET(`if`(status = 3, coupon_template_id, NULL))),
                                x -> CONCAT('(', x, ')')))           AS has_redeemed_coupon_list

     , CONCAT_WS(',', TRANSFORM(ARRAY_SORT(COLLECT_SET(`if`(status = 4, coupon_template_id, NULL))),
                                x -> CONCAT('(', x, ')')))           AS has_expired_coupon_list
     , CONCAT_WS(',', TRANSFORM(ARRAY_SORT(COLLECT_SET(coupon_template_id)),
                                x -> CONCAT('(', x, ')')))           AS has_issued_coupon_list
     , SUM(IF(SUBSTR(end_time, 1, 10) BETWEEN DATE_FORMAT(DATE_ADD('${execution_date}', 1), 'yyyy-MM-dd')
                  AND DATE_FORMAT(DATE_ADD('${execution_date}', 3), 'yyyy-MM-dd') AND status = 1, 1,
              0))                                                    AS num_of_coupon_expired_3days
FROM sahm_dwd.dwd_mkt_member_coupon_df
WHERE DATE_FORMAT(created_time, 'yyyy-MM-dd') <= '${execution_date}'
  AND status <> 0
GROUP BY member_id;


-- 电话营销数据
DROP VIEW IF EXISTS tmp_telephone_marketing_data;

CREATE TEMPORARY VIEW tmp_telephone_marketing_data AS
SELECT member_id
     , DATE_FORMAT(MIN(created_time), 'yyyy-MM-dd HH:mm:ss') AS first_tele_sales_time
FROM sahm_dwd.dwd_sa_mkt_call_task_item_info_df
WHERE DATE_FORMAT(created_time, 'yyyy-MM-dd') <= '${execution_date}'
  AND call_status = 3 -- 已完成外呼任务
GROUP BY member_id;


-- 行情订阅数据
DROP VIEW IF EXISTS tmp_hq_subscribe_data;

CREATE TEMPORARY VIEW tmp_hq_subscribe_data AS
SELECT mo.member_id
     , COUNT(1)                                                        AS purchase_cnt
     , DATE_FORMAT(MIN(mo.order_delivery_time), 'yyyy-MM-dd HH:mm:ss') AS first_purchase_time
     , DATE_FORMAT(MIN(IF(mo.member_sub_id IS NOT NULL, mo.order_delivery_time, NULL)),
                   'yyyy-MM-dd HH:mm:ss')                              AS first_renewal_purchase_time
     , MAX(IF(mo.member_sub_id IS NOT NULL, 1, 0))                     AS is_renewed_market_quotation
FROM sahm_dwd.dwd_sa_trd_mall_order_df mo
WHERE DATE_FORMAT(mo.created_time, 'yyyy-MM-dd') <= '${execution_date}'
  AND mo.mall_type = 1      -- 行情商城
  AND mo.order_status = 120 -- 已完成
  AND mo.deleted = 0
GROUP BY mo.member_id;


-- 行情续订数据
DROP VIEW IF EXISTS tmp_hq_auto_subscribe_data;

CREATE TEMPORARY VIEW tmp_hq_auto_subscribe_data AS
SELECT member_id
     , MAX(IF(status = 1, 1, 0)) AS is_auto_renewed_market_quotation
     , '月度'                    AS market_quotation_payment_cycle
FROM sahm_dwd.dwd_sa_trd_mall_member_sub_df
WHERE DATE_FORMAT(created_time, 'yyyy-MM-dd') <= '${execution_date}'
  AND mall_type = 1
GROUP BY member_id;


-- 当前是否有行情权限
DROP VIEW IF EXISTS tmp_hq_permission_available;

CREATE TEMPORARY VIEW tmp_hq_permission_available AS
SELECT member_id
     , MAX(IF(permission == 1, 1, 0))  AS is_having_us_nasdapbasic      --当前是否有美股NasdaqBasic行情
     , MAX(IF(permission == 2, 1, 0))  AS is_having_us_nationalbbo      --当前是否有美股NationalBBO行情
     , MAX(IF(permission == 3, 1, 0))  AS is_having_us_nyse_arcabook    --当前是否有美股NYSEArcabook行情
     , MAX(IF(permission == 4, 1, 0))  AS is_having_us_nasdaq_totalview --当前是否有美股NASDAQTotalView行情
     , MAX(IF(permission == 5, 1, 0))  AS is_having_sa_bestprice        --当前是否有沙股BestPrice行情
     , MAX(IF(permission == 6, 1, 0))  AS is_having_sa_marketdepth      --当前是否有沙股MarketDepth行情
     , MAX(IF(permission == 7, 1, 0))  AS is_having_sa_premium          --当前是否有沙股Premium行情
     , MAX(IF(permission == 11, 1, 0)) AS is_having_us_option           --当前是否有美股USOption行情
FROM sahm_dwd.dwd_sas_agt_member_hq_permission_df t
WHERE end_date >= '${execution_date}'
  AND status = 1
GROUP BY member_id;


-- 是否买过行情权限
DROP VIEW IF EXISTS tmp_hq_permission_buy;

CREATE TEMPORARY VIEW tmp_hq_permission_buy AS
SELECT member_id
     , MAX(IF(permission == 1, 1, 0))  AS is_buy_us_nasdapbasic      --是否买过美股NasdaqBasic行情
     , MAX(IF(permission == 2, 1, 0))  AS is_buy_us_nationalbbo      --是否买过美股NationalBBO行情
     , MAX(IF(permission == 3, 1, 0))  AS is_buy_us_nyse_arcabook    --是否买过美股NYSEArcabook行情
     , MAX(IF(permission == 4, 1, 0))  AS is_buy_us_nasdaq_totalview --是否买过美股NASDAQTotalView行情
     , MAX(IF(permission == 5, 1, 0))  AS is_buy_sa_bestprice        --是否买过沙股BestPrice行情
     , MAX(IF(permission == 6, 1, 0))  AS is_buy_sa_marketdepth      --是否买过沙股MarketDepth行情
     , MAX(IF(permission == 7, 1, 0))  AS is_buy_sa_premium          --是否买过沙股Premium行情
     , MAX(IF(permission == 11, 1, 0)) AS is_buy_us_option           --是否买过美股USOption行情
FROM sahm_dwd.dwd_sas_trd_member_hq_permission_log_di t
WHERE oper_source NOT IN (1, 2)
GROUP BY member_id;


-- 写入最终结果
INSERT OVERWRITE TABLE sahm_ads.ads_sa_user_profile_marketing_attribute_di PARTITION (ds)
SELECT '${execution_date}'                                               AS init_date
     , uf.member_id
     , uf.hs_no
     , uf.client_id
     , uf.account_owner_id
     , IF(mi1.inviter_member_id IS NOT NULL, 1, 0)                       AS is_inviter
     , COALESCE(mi1.is_invite_signup, 0)                                 AS is_invite_signup
     , COALESCE(mi1.is_invite_account_opening, 0)                        AS is_invite_account_opening
     , COALESCE(mi1.is_invite_deposit, 0)                                AS is_invite_deposit
     , COALESCE(mi1.total_number_of_invitees, 0)                         AS total_number_of_invitees
     , COALESCE(mi1.total_number_of_invited_signups, 0)                  AS total_number_of_invited_signups
     , COALESCE(mi1.total_number_of_invited_account_openings, 0)         AS total_number_of_invited_account_openings
     , COALESCE(mi1.total_number_of_invited_deposits, 0)                 AS total_number_of_invited_deposits
     , IF(mi2.member_id IS NOT NULL, 1, 0)                               AS is_invitee
     , COALESCE(mi2.is_invited_signup, 0)                                AS is_invited_signup
     , mi2.invited_signup_time
     , COALESCE(mi2.is_invited_account_opening, 0)                       AS is_invited_account_opening
     , mi2.invited_account_opening_time
     , COALESCE(mi2.is_invited_deposit, 0)                               AS is_invited_deposit
     , mi2.invited_deposit_time
     , IF(mi1.inviter_member_id IS NOT NULL AND mi2.member_id IS NOT NULL, 1,
          0)                                                             AS is_2rd_level_inviter
     , IF(mi1.is_invite_signup = 1 AND mi2.member_id IS NOT NULL, 1, 0)  AS is_2rd_level_invite_signup
     , IF(mi1.is_invite_account_opening = 1 AND mi2.member_id IS NOT NULL, 1,
          0)                                                             AS is_2rd_level_invite_account_opening
     , IF(mi1.is_invite_deposit = 1 AND mi2.member_id IS NOT NULL, 1, 0) AS is_2rd_level_invite_deposit
     , IF(mi1.inviter_member_id IS NOT NULL AND mi2.member_id IS NOT NULL, mi1.total_number_of_invited_signups,
          0)                                                             AS number_of_2rd_level_invite_signups
     , IF(mi1.inviter_member_id IS NOT NULL AND mi2.member_id IS NOT NULL, mi1.total_number_of_invited_account_openings,
          0)                                                             AS number_of_2rd_level_invite_account_openings
     , IF(mi1.inviter_member_id IS NOT NULL AND mi2.member_id IS NOT NULL, mi1.total_number_of_invited_deposits,
          0)                                                             AS number_of_2rd_level_invite_deposits
     , IF(mi1.inviter_member_id IS NOT NULL AND mi2.member_id IS NOT NULL,
          mi1.total_number_of_invited_deposits_standard,
          0)                                                             AS number_of_2rd_level_invite_qualified_deposit
     , IF(mi1.inviter_member_id IS NOT NULL AND mi2.member_id IS NOT NULL, mi1.total_invite_us_stock_account_openings,
          0)                                                             AS number_of_2rd_level_invite_us_account_open
     , IF(mi1.inviter_member_id IS NOT NULL AND mi2.member_id IS NOT NULL,
          mi1.total_invite_saudi_stock_account_openings,
          0)                                                             AS number_of_2rd_level_invite_sa_account_open
     , IF(mc.is_stock_card_issued = 1, 1, 0)                             AS is_stock_card_issued
     , COALESCE(mc.number_of_stock_cards_issued, 0)                      AS number_of_stock_cards_issued
     , COALESCE(mc.number_of_stock_cards_activated, 0)                   AS number_of_stock_cards_activated
     , COALESCE(mc.number_of_stock_cards_redeemed, 0)                    AS number_of_stock_cards_redeemed
     , COALESCE(mc.number_of_stock_cards_expired, 0)                     AS number_of_stock_cards_expired
     , IF(mc.is_market_quotation_card_issued = 1, 1, 0)                  AS is_market_quotation_card_issued
     , COALESCE(mc.number_of_market_quotation_cards_issued, 0)           AS number_of_market_quotation_cards_issued
     , COALESCE(mc.number_of_market_quotation_cards_activated, 0)        AS number_of_market_quotation_cards_activated
     , COALESCE(mc.number_of_market_quotation_cards_redeemed, 0)         AS number_of_market_quotation_cards_redeemed
     , COALESCE(mc.number_of_market_quotation_cards_expired, 0)          AS number_of_market_quotation_cards_expired
     , IF(mc.is_commission_card_issued = 1, 1, 0)                        AS is_commission_card_issued
     , COALESCE(mc.number_of_commission_cards_issued, 0)                 AS number_of_commission_cards_issued
     , COALESCE(mc.number_of_commission_cards_activated, 0)              AS number_of_commission_cards_activated
     , COALESCE(mc.number_of_commission_cards_redeemed, 0)               AS number_of_commission_cards_redeemed
     , COALESCE(mc.number_of_commission_cards_expired, 0)                AS number_of_commission_cards_expired
     , IF(ctii.member_id IS NOT NULL, 1, 0)                              AS is_tele_answer
     , ctii.first_tele_sales_time                                        AS first_tele_answer_time
     , ROUND((UNIX_TIMESTAMP(uf.assets_in_time) - UNIX_TIMESTAMP(ctii.first_tele_sales_time)) / 60,
             2)                                                          AS first_tele_answer_to_first_deposit_time_interval
     , IF(mms.member_id IS NOT NULL, 1, 0)                               AS is_purchased_market_quotation
     , IF(mms.purchase_cnt > 0, 1, 0)                                    AS is_first_time_purchase_market_quotation
     , mms.first_purchase_time                                           AS first_market_quotation_purchase_time
     , ROUND((UNIX_TIMESTAMP(mms.first_renewal_purchase_time) - UNIX_TIMESTAMP(mms.first_purchase_time)) / 60,
             2)                                                          AS first_renewal_to_first_purchase_time_interval
     , IF(has.member_id IS NOT NULL, 1, 0)                               AS is_renewed_market_quotation
     , COALESCE(has.is_auto_renewed_market_quotation, 0)                 AS is_auto_renewed_market_quotation
     , has.market_quotation_payment_cycle
     , COALESCE(hqa.is_having_us_nasdapbasic, 0)                         AS is_having_us_nasdapbasic
     , COALESCE(hqa.is_having_us_nationalbbo, 0)                         AS is_having_us_nationalbbo
     , COALESCE(hqa.is_having_us_nyse_arcabook, 0)                       AS is_having_us_nyse_arcabook
     , COALESCE(hqa.is_having_us_nasdaq_totalview, 0)                    AS is_having_us_nasdaq_totalview
     , COALESCE(hqa.is_having_sa_bestprice, 0)                           AS is_having_sa_bestprice
     , COALESCE(hqa.is_having_sa_marketdepth, 0)                         AS is_having_sa_marketdepth
     , COALESCE(hqa.is_having_sa_premium, 0)                             AS is_having_sa_premium
     , COALESCE(hqa.is_having_us_option, 0)                              AS is_having_us_option
     , COALESCE(hqb.is_buy_us_nasdapbasic, 0)                            AS is_buy_us_nasdapbasic
     , COALESCE(hqb.is_buy_us_nationalbbo, 0)                            AS is_buy_us_nationalbbo
     , COALESCE(hqb.is_buy_us_nyse_arcabook, 0)                          AS is_buy_us_nyse_arcabook
     , COALESCE(hqb.is_buy_us_nasdaq_totalview, 0)                       AS is_buy_us_nasdaq_totalview
     , COALESCE(hqb.is_buy_sa_bestprice, 0)                              AS is_buy_sa_bestprice
     , COALESCE(hqb.is_buy_sa_marketdepth, 0)                            AS is_buy_sa_marketdepth
     , COALESCE(hqb.is_buy_sa_premium, 0)                                AS is_buy_sa_premium
     , COALESCE(hqb.is_buy_us_option, 0)                                 AS is_buy_us_option
     , COALESCE(mi1.total_number_of_invited_deposits_standard, 0)        AS num_of_assets_qualifited
     , mi2.signup_inviter_id
     , mi2.acct_opening_inviter_id
     , mi2.deposit_inviter_id
     , mc.hasnt_redeemed_coupon_list
     , mc.is_redeeming_coupon_list
     , mc.has_redeemed_coupon_list
     , mc.has_expired_coupon_list
     , mc.has_issued_coupon_list
     , mc.num_of_coupon_expired_3days
     , 'system'                                                          AS created_by
     , 'system'                                                          AS updated_by
     , CURRENT_TIMESTAMP()                                               AS created_time
     , CURRENT_TIMESTAMP()                                               AS updated_time
     , '${execution_date}'                                               AS ds
FROM tmp_user_first_data uf
LEFT JOIN tmp_inviter_data mi1
ON uf.member_id = mi1.inviter_member_id
LEFT JOIN tmp_invitee_data mi2
ON uf.member_id = mi2.member_id
LEFT JOIN tmp_coupon_data mc
ON uf.member_id = mc.member_id
LEFT JOIN tmp_telephone_marketing_data ctii
ON uf.member_id = ctii.member_id
LEFT JOIN tmp_hq_subscribe_data mms
ON uf.member_id = mms.member_id
LEFT JOIN tmp_hq_auto_subscribe_data has
ON uf.member_id = has.member_id
LEFT JOIN tmp_hq_permission_available hqa -- hq avaliable
ON uf.member_id = hqa.member_id
LEFT JOIN tmp_hq_permission_buy hqb -- hq buy
ON uf.member_id = hqb.member_id
WHERE mi1.inviter_member_id IS NOT NULL
   OR mi2.member_id IS NOT NULL
   OR mc.member_id IS NOT NULL
   OR ctii.member_id IS NOT NULL
   OR mms.member_id IS NOT NULL
   OR has.member_id IS NOT NULL
   OR hqa.member_id IS NOT NULL
   OR hqb.member_id IS NOT NULL
;