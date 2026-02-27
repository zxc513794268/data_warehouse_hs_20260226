CREATE OR REPLACE VIEW sahm_dwd.view_base_account_capital_journal_di_sahm
            (
             id,
             report_no COMMENT "报表编号",
             report_date COMMENT "报表日期",
             trade_date COMMENT "交易日期",
             account_owner_id COMMENT "客户号",
             business_type COMMENT "业务类别",
             currency COMMENT "币种",
             serial_no COMMENT "流水号",
             biz_type COMMENT "业务类别",
             biz_code COMMENT "业务代码",
             deposit COMMENT "存款金额",
             withdrawal COMMENT "取款金额",
             narrative COMMENT "备注",
             from_source_id COMMENT "源ID",
             occur_time COMMENT "发生时间",
             features COMMENT "json字段",
             create_time COMMENT "创建时间",
             update_time COMMENT "更新时间",
             occur_amount COMMENT "发生数量",
             balance_log_date COMMENT "营业日",
             value_date COMMENT "生效日",
             account_executive COMMENT "操作人",
             base_money_account_id COMMENT "资金号",
             our_account_code_from_bank COMMENT "公司银行code",
             our_bank_name COMMENT "公司银行名称",
             our_bank_english_name COMMENT "公司银行英文名",
             our_bank_swift_code COMMENT "公司银行swift代码",
             from_source_type COMMENT "features字段中的 fromSourceType",
             features_from_source_id COMMENT "features字段中的 fromSourceId",
             features_ref_num COMMENT "features字段中的 bankReferenceNumber",
             actual_increase_date COMMENT "系统真实拉取到账记录的时间",
             payment_id COMMENT "features字段中的paymentId",
             business_code_name_en COMMENT "biz_code的英文名称",
             ds COMMENT "分区"
                )
AS
SELECT a.id
     , e.report_no
     , DATE_FORMAT(a.balance_log_date, '%Y%m%d')                      AS report_date
     , DATE_FORMAT(a.trade_date, '%Y%m%d')                            AS trade_date
     , a.account_owner_id
     , a.transfer_biz_type                                            AS business_type
     , CASE
           WHEN (a.money_type = 1)  THEN 'CNY'
           WHEN (a.money_type = 2)  THEN 'HKD'
           WHEN (a.money_type = 4)  THEN 'USD'
           WHEN (a.money_type = 8)  THEN 'SGD'
           WHEN (a.money_type = 16) THEN 'MYR'
           WHEN (a.money_type = 32) THEN 'SAR'
    END                                                               AS currency
     , a.id                                                           AS serial_no
     , CASE
           WHEN (a.transfer_biz_type = 42) THEN 1
           WHEN (a.add_amount > 0)         THEN 1
           WHEN (a.add_amount <= 0)        THEN 2
    END                                                               AS biz_type
     , a.other_biz_code                                               AS biz_code
     , CASE
           WHEN (a.transfer_biz_type = 42) THEN a.add_amount
           WHEN (a.add_amount > 0)         THEN a.add_amount
           ELSE 0 END                                                 AS deposit
     , CASE
           WHEN (a.add_amount <= 0) THEN (a.add_amount * -1)
           ELSE 0 END                                                 AS withdrawal
     , IF((CHAR_LENGTH(a.biz_desc)) = 0, a.notes, a.biz_desc)         AS narrative
     , a.from_source_id
     , DATE_FORMAT(a.create_time_utc, '%Y-%m-%d %H:%i:%S')            AS occur_time
     , CONCAT('{"operatorId":"', IFNULL(a.operator_id, ''), '","operatorName":"',
              IFNULL(a.operator_name, ''), '","notes":"', IFNULL(a.notes, ''),
              '","ourAccountShortCode":"', IFNULL(a.our_account_short_code, ''),
              '","ourAccountCodeFromBank":"', IFNULL(a.our_account_code_from_bank, ''),
              '"}')                                                   AS features
     , CURRENT_TIMESTAMP()                                            AS create_time
     , CURRENT_TIMESTAMP()                                            AS update_time
     , CASE
           WHEN (a.add_amount IS NULL) THEN 0
           ELSE a.add_amount END                                      AS occur_amount
     , CAST(a.balance_log_date AS BIGINT)                             AS balance_log_date
     , IF(a.effective_date > 0, a.effective_date, a.balance_log_date) AS value_date
     , a.login_id                                                     AS account_executive
     , a.base_money_account_id
     , a.our_account_code_from_bank
     , c.bank_name                                                    AS our_bank_name
     , c.bank_name_en                                                 AS our_bank_english_name
     , c.swift_code                                                   AS our_bank_swift_code
     , a.from_source_type
     , a.features_from_source_id
     , a.features_ref_num
     , bar.actual_increase_date
     , a.payment_id
     , e.english_name                                                 AS business_code_name_en
     , CAST(a.balance_log_date AS DATE)                               AS ds
FROM (
         SELECT id
              , balance_log_date
              , trade_date
              , account_owner_id
              , transfer_biz_type
              , money_type
              , money_account_balance_id
              , end_money_current_balance
              , end_money_out_freeze_amount
              , end_law_freeze_asset_balance
              , end_other_freeze_asset_balance
              , end_money_out_today
              , end_money_in_today
              , end_penalty
              , end_inflated_amount
              , transfer_direction
              , add_amount
              , other_biz_code
              , biz_desc
              , notes
              , create_time_utc
              , operator_id
              , operator_name
              , our_account_short_code
              , our_account_code_from_bank
              , effective_date
              , login_id
              , base_money_account_id
              , features
              , from_source_id
              , CAST((parse_json(features) -> '$.fromSourceType') AS BIGINT)            AS from_source_type
              , CAST((parse_json(features) -> '$.fromSourceId') AS BIGINT)              AS features_from_source_id
              , CAST((parse_json(features) -> '$.bankReferenceNumber') AS VARCHAR(100)) AS features_ref_num
              , get_json_string(features, '$.paymentId')                                AS payment_id
         FROM sahm_ods.ods_bss_assetbiz_money_account_balance_log
         WHERE status <> -99
     ) a
INNER JOIN (
               SELECT biz_code
                    , report_no
                    , english_name
               FROM sahm_ods.ods_hs_report_report_include_biz_code
               WHERE report_no IN (14, 97)
                 AND biz_code_type = 2
                 AND biz_data_type = 1
                 AND status = 1
           ) e
ON a.transfer_biz_type = e.biz_code
LEFT JOIN (
              SELECT bank_name
                   , bank_name_en
                   , bank_bic       AS swift_code
                   , account_no
                   , CASE
                         WHEN (currency_bit = 1) THEN 32
                         WHEN (currency_bit = 3) THEN 32
                         ELSE 0 END AS currency_sar
                   , CASE
                         WHEN (currency_bit = 2) THEN 4
                         WHEN (currency_bit = 3) THEN 4
                         ELSE 0 END AS currency_usd
              FROM sahm_ods.ods_hs_crm_money_broker_bank_card
              WHERE status = 1
          ) c
ON (c.account_no = a.our_account_code_from_bank) AND
   ((c.currency_sar = a.money_type) OR (c.currency_usd = a.money_type))
LEFT JOIN (
              SELECT business_no
                   , created_date
                   , DATE_FORMAT(created_date, '%Y-%m-%d %H:%i:%S') AS actual_increase_date
              FROM sahm_ods.ods_hs_crm_money_broker_bank_arrival_record
              WHERE charge_type = 2 -- applepay
          ) bar
ON a.features_ref_num = bar.business_no;