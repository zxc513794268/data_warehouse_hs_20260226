/*
@author:   junpeng.quan
@time:     2025/5/7 11:52
@version:  1.0.0
@desc:     沙特206号报表, Sahm Capital Mutual Fund Investing activity
@modify:
dwd_sas_agt_margin_contract_di
dws_sas_pty_user_info_df
dwd_sas_acc_asset_account_df
dwd_sas_acc_customer_asset_account_df
dws_sas_pub_user_first_data_df
dwd_sa_agt_score_audit_record_di
dwd_sas_trd_money_account_balance_log_di
dwd_sas_pub_report_include_biz_code_df
*/

-- 优先拿出A部分流水数据，后续的在流水数据基础上进行补充
DROP VIEW IF EXISTS margin_contract_detail;

CREATE TEMPORARY VIEW margin_contract_detail AS
SELECT u.hs_no                  AS sahm_id
     , m.account_owner_id       AS account_owner_id
     , u.english_name           AS client_name
     , m.base_money_account_id  AS murabaha_asset_account
     , aa.exchange_inverstor_id AS inverstor_id
     , caa.third_account        AS csd_account
     , m.id                     AS murabaha_contract_no
     , m.margin_start_date
     , m.contract_date
     , m.margin_end_date
     , m.currency
     , m.margin_trade_limit     AS facility_limit_amount
     , CASE
           WHEN m.margin_type = 2 THEN m.mura_profit_interest_fee + m.mura_profit_interest_fee_vat
           WHEN m.margin_type = 3 THEN m.fee_amount + m.vat_fee_amount
    END                         AS profit_interest_fee
     , CASE
           WHEN f.open_date < '2024-07-09' THEN f.open_date
           WHEN sar.member_id IS NOT NULL  THEN GREATEST(sar.done_date, f.open_date)
           ELSE '' END          AS account_opening_date -- 账户激活时间，非开户时间（同48号报表逻辑）
     , margin_status
     , contract_type
     , margin_type
     , interest
FROM (
         SELECT account_owner_id
              , base_money_account_id
              , id
              , margin_start_date
              , margin_end_date                                                         AS contract_date
              , COALESCE(DATE_FORMAT(margin_rescind_date, 'yyyyMMdd'), margin_end_date) AS margin_end_date
              , currency
              , margin_trade_limit
              , mura_profit_interest_fee
              , mura_profit_interest_fee_vat
              , CASE
                    WHEN margin_status = 1 THEN 'PRE_NORMAL'
                    WHEN margin_status = 2 THEN 'NORMAL'
                    WHEN margin_status = 3 THEN 'FROZEN'
                    WHEN margin_status = 4 THEN 'PRE_CLOSED'
                    WHEN margin_status = 5 THEN 'CLOSED'
                    WHEN margin_status = 6 THEN 'OVERDUE'
                    WHEN margin_status = 7 THEN 'ABORT'
                    WHEN margin_status = 8 THEN 'APPLY_CLOSED'
                    ELSE margin_status END                                              AS margin_status
              , CASE
                    WHEN margin_type = 2 THEN 'Murabaha'
                    WHEN margin_type = 3 THEN 'Free Margin'
             END                                                                        AS contract_type
              , CASE
                    WHEN margin_type = 2 THEN 0.08
                    WHEN margin_type = 3 THEN 0.01 END                                  AS interest
              , margin_type
              , fee_amount
              , vat_fee_amount
         FROM sahm_dwd.dwd_sas_agt_margin_contract_di
         WHERE ds = '${exec_date}'
           AND delete_flag = 1 -- 删除标记，1-未删除
           AND margin_type IN (2, 3)
     ) m
LEFT JOIN (
              SELECT bss_id
                   , hs_no
                   , english_name
                   , member_id
              FROM sahm_dws.dws_sas_pty_user_info_df
          ) u
ON m.account_owner_id = u.bss_id
LEFT JOIN (
              SELECT fund_account
                   , exchange_inverstor_id
              FROM sahm_dwd.dwd_sas_acc_asset_account_df
          ) aa
ON m.base_money_account_id = aa.fund_account
LEFT JOIN (
              SELECT fund_account
                   , third_account -- csd account
              FROM sahm_dwd.dwd_sas_acc_customer_asset_account_df
              WHERE status = 1 -- 正常
          ) caa
ON m.base_money_account_id = caa.fund_account
LEFT JOIN (
              SELECT account_owner_id
                   , open_date
              FROM sahm_dws.dws_sas_pub_user_first_data_df
          ) f
ON m.account_owner_id = f.account_owner_id
LEFT JOIN (
              SELECT member_id
                   , SUBSTR(MAX(done_time), 1, 10) AS done_date
              FROM sahm_dwd.dwd_sa_agt_score_audit_record_di
              WHERE ds <= '${exec_date}'
                AND status = 3       -- 已完成
                AND source_type = 10 -- 开户
                AND source_sub_type = 'OPEN_ACCOUNT'
              GROUP BY member_id
          ) sar
ON u.member_id = sar.member_id;

-- 对数据进行cache操作，方便后边多次使用
CACHE TABLE margin_contract_detail;

-- 补充B类未记录的额度划转和收回记录
DROP VIEW IF EXISTS fill_the_missing_data;

CREATE TEMPORARY VIEW fill_the_missing_data AS
    -- 1. A类额度划转记录
SELECT sahm_id
     , account_owner_id
     , client_name
     , murabaha_asset_account
     , inverstor_id
     , csd_account
     , murabaha_contract_no
     , margin_start_date
     , contract_date
     , margin_end_date
     , currency
     , facility_limit_amount
     , profit_interest_fee
     , account_opening_date
     , CONCAT(murabaha_contract_no, margin_start_date, '01')                         AS transaction_reference
     , 'D'                                                                           AS d_w
     , CASE
           WHEN margin_type = 2 THEN 'Murabaha Contract Credit Limit'
           WHEN margin_type = 3 THEN 'Free Margin Trading Contract Credit Limit' END AS transaction_type
     , margin_start_date                                                             AS transaction_date
     , facility_limit_amount                                                         AS total_amount_paid
     , CASE
           WHEN margin_type = 2 THEN 'Murabaha Contract Credit Limit'
           WHEN margin_type = 3 THEN 'Free Margin Trading Contract Credit Limit' END AS narrative
     , ''                                                                            AS input_person
     , ''                                                                            AS bank_name
     , ''                                                                            AS bank_account
     , 1                                                                             AS order_col
     , margin_status
     , contract_type
     , NULL                                                                          AS money_account_balance_log_id
     , interest
FROM margin_contract_detail
WHERE margin_start_date <= DATE_FORMAT('${exec_date}', 'yyyyMMdd')
UNION ALL
-- 2. B类流水数据
SELECT mcd.sahm_id
     , mcd.account_owner_id
     , mcd.client_name
     , mcd.murabaha_asset_account
     , mcd.inverstor_id
     , mcd.csd_account
     , mcd.murabaha_contract_no
     , mcd.margin_start_date
     , mcd.contract_date
     , mcd.margin_end_date
     , mcd.currency
     , mcd.facility_limit_amount
     , mcd.profit_interest_fee
     , mcd.account_opening_date
     , CONCAT(mcd.murabaha_contract_no, mabl.id)      AS transaction_reference
     , CASE
           WHEN mabl.add_amount >= 0 THEN 'D'
           WHEN mabl.add_amount < 0  THEN 'W'
           ELSE '' END                                AS d_w
     , ribc.english_name                              AS transaction_type
     , DATE_FORMAT(mabl.balance_log_date, 'yyyyMMdd') AS transaction_date
     , mabl.add_amount                                AS total_amount_paid
     , mabl.biz_desc                                  AS narrative
     , mabl.operator_id                               AS input_person
     , mabl.our_account_short_code                    AS bank_name
     , mabl.our_account_code_from_bank                AS bank_account
     , 2                                              AS order_col
     , mcd.margin_status
     , mcd.contract_type
     , mabl.id                                        AS money_account_balance_log_id
     , mcd.interest
FROM (
         SELECT sahm_id
              , account_owner_id
              , client_name
              , murabaha_asset_account
              , inverstor_id
              , csd_account
              , murabaha_contract_no
              , margin_start_date
              , contract_date
              , margin_end_date
              , currency
              , facility_limit_amount
              , profit_interest_fee
              , account_opening_date
              , margin_status
              , contract_type
              , interest
         FROM margin_contract_detail
     ) mcd
INNER JOIN ( -- 获取合约对应流水数据
               SELECT GET_JSON_OBJECT(features, '$.marginContractId') AS margin_contract_id
                    , id
                    , add_amount
                    , transfer_biz_type
                    , balance_log_date
                    , biz_desc
                    , operator_id
                    , our_account_short_code
                    , our_account_code_from_bank
               FROM sahm_dwd.dwd_sas_trd_money_account_balance_log_di
               WHERE ds <= '${exec_date}'
                 AND status = 1 -- normal
                 AND GET_JSON_OBJECT(features, '$.marginContractId') IS NOT NULL
                 AND transfer_biz_type IN (512, 514, 575) -- 猜测只用取512流水，需确认
           ) mabl
ON mcd.murabaha_contract_no = mabl.margin_contract_id
LEFT JOIN ( -- 获取biz code的描述信息
              SELECT biz_code
                   , english_name
              FROM sahm_dwd.dwd_sas_pub_report_include_biz_code_df
              WHERE status = 1 -- 有效
                AND report_no = 8888 -- 通用
          ) ribc
ON mabl.transfer_biz_type = ribc.biz_code
UNION ALL
-- 3. A类收回记录
SELECT sahm_id
     , account_owner_id
     , client_name
     , murabaha_asset_account
     , inverstor_id
     , csd_account
     , murabaha_contract_no
     , margin_start_date
     , contract_date
     , margin_end_date
     , currency
     , facility_limit_amount
     , profit_interest_fee
     , account_opening_date
     , CONCAT(murabaha_contract_no, margin_start_date, '02')                                  AS transaction_reference
     , 'W'                                                                                    AS d_w
     , CASE
           WHEN margin_type = 2 THEN 'Recovery Murabaha Contract Credit Limit'
           WHEN margin_type = 3 THEN 'Recovery Free Margin Trading Contract Credit Limit'
    END                                                                                       AS transaction_type
     , margin_end_date                                                                        AS transaction_date
     , -1 * facility_limit_amount                                                             AS total_amount_paid
     , CASE
           WHEN margin_type = 2 THEN 'Recovery Murabaha Contract Credit Limit'
           WHEN margin_type = 3 THEN 'Recovery Free Margin Trading Contract Credit Limit' END AS narrative
     , ''                                                                                     AS input_person
     , ''                                                                                     AS bank_name
     , ''                                                                                     AS bank_account
     , 3                                                                                      AS order_col
     , margin_status
     , contract_type
     , NULL                                                                                   AS money_account_balance_log_id
     , interest
FROM margin_contract_detail
WHERE margin_end_date IS NOT NULL
  AND margin_end_date <= DATE_FORMAT('${exec_date}', 'yyyyMMdd')
;


-- 结果数据落地
INSERT OVERWRITE TABLE sahm_ads.ads_sa_bss_report_mutual_fund_investing_di PARTITION (ds)
SELECT '${exec_date}'                                AS init_date
     , sahm_id
     , account_owner_id
     , client_name
     , murabaha_asset_account
     , inverstor_id
     , csd_account
     , contract_type
     , murabaha_contract_no
     , ''                                            AS funds_margin_source
     , margin_status
     , margin_start_date
     , contract_date
     , margin_end_date
     , interest
     , currency
     , facility_limit_amount
     , profit_interest_fee
     , DATE_FORMAT(account_opening_date, 'yyyyMMdd') AS account_opening_date
     , transaction_reference
     , d_w
     , transaction_type
     , transaction_date
     , total_amount_paid
     , narrative
     , input_person
     , bank_name
     , bank_account
     , order_col
     , money_account_balance_log_id
     , `current_timestamp`()                         AS created_time
     , 'system'                                      AS created_by
     , '${exec_date}'                                AS ds
FROM fill_the_missing_data;