CREATE OR REPLACE VIEW sahm_dwd.view_account_capital_journal_info_sahm
            (
             id,
             report_no COMMENT "报表编号",
             report_date COMMENT "报表日期",
             trade_date COMMENT "交易日期",
             actual_increase_date_nodash comment "系统真实拉取到账记录的日期，格式:20250101",
             hs_client_code COMMENT "bss客户号",
             fund_account COMMENT "资金号",
             account_owner_id COMMENT "客户号",
             english_name COMMENT "客户姓名",
             org_flag COMMENT "客户类别",
             account_category COMMENT "账户类别",
             value_date COMMENT "生效日期",
             business_type COMMENT "业务类别",
             currency COMMENT "币种",
             serial_no COMMENT "流水号",
             deposit COMMENT "存入金额",
             withdrawal COMMENT "取出金额",
             narrative COMMENT "备注",
             from_source_id COMMENT "源ID",
             occur_time COMMENT "发生时间",
             features COMMENT "json字段",
             create_time COMMENT "创建时间",
             update_time COMMENT "更新时间",
             our_bank_name COMMENT "公司银行名称",
             our_bank_english_name COMMENT "公司银行英文名称",
             our_bank_swift_code COMMENT "公司银行swift code",
             our_account_code_from_bank COMMENT "公司银行code",
             occur_amount COMMENT "发生数量",
             occur_date COMMENT "发生日期",
             balance_log_date COMMENT "营业日",
             biz_type COMMENT "业务类别",
             narrative_code COMMENT "bizCode",
             account_executive COMMENT "操作人",
             settle_flag_bit,
             batch,
             encrypted,
             base_money_account_id COMMENT "资金号",
             main_flag,
             agent COMMENT "代理商",
             at_that_moment_adviser_account,
             latest_adviser_account,
             account_status COMMENT "账户状态",
             from_source_type COMMENT "features字段中的 fromSourceType",
             features_from_source_id COMMENT "features字段中的 fromSourceId",
             ref_num COMMENT "到账id",
             actual_increase_date COMMENT "系统真实拉取到账记录的时间",
             payment_id COMMENT "features字段中的paymentId",
             business_code_name_en COMMENT "biz_code的英文名称"
                )
AS
SELECT a.id
     , a.report_no
     , a.report_date
     , a.trade_date
     , DATE_FORMAT(a.actual_increase_date, '%Y%m%d') AS actual_increase_date_nodash
     , SUBSTR(a.account_owner_id, 2)                 AS hs_client_code
     , a.base_money_account_id                       AS fund_account
     , a.account_owner_id
     , b.english_name
     , b.org_flag
     , b.money_account_category                      AS account_category
     , a.value_date
     , a.business_type
     , a.currency
     , a.serial_no
     , CAST(a.deposit AS DOUBLE)                     AS deposit
     , a.withdrawal
     , a.narrative
     , a.from_source_id
     , a.occur_time
     , a.features
     , a.create_time
     , a.update_time
     , a.our_bank_name
     , a.our_bank_english_name
     , a.our_bank_swift_code
     , a.our_account_code_from_bank
     , a.occur_amount
     , DATE_FORMAT(a.balance_log_date, '%Y%m%d')     AS occur_date
     , CAST(a.balance_log_date AS BIGINT)            AS balance_log_date
     , a.biz_type
     , a.biz_code                                    AS narrative_code
     , a.account_executive
     , NULL                                          AS settle_flag_bit
     , 1                                             AS batch
     , NULL                                          AS encrypted
     , a.base_money_account_id
     , b.priority_level                              AS main_flag
     , CASE

           WHEN (c.end_adviser_account IS NOT NULL) THEN
               c.end_adviser_account
           WHEN (d.end_adviser_account IS NOT NULL) THEN
               d.end_adviser_account
           ELSE '1000'
    END                                              AS agent
     , c.end_adviser_account                         AS at_that_moment_adviser_account
     , d.end_adviser_account                         AS latest_adviser_account
     , b.account_status
     , a.from_source_type
     , a.features_from_source_id
     , CASE
           WHEN a.features_ref_num IS NOT NULL THEN `a`.features_ref_num
           ELSE
               CASE
                   WHEN a.from_source_type = 3231001 THEN deposit.ref_num
                   WHEN a.from_source_type = 3231002 THEN withdraw.ref_num
                   WHEN a.from_source_type = 3231007 THEN unclaim.ref_num
                   ELSE ''
                   END
    END                                              AS ref_num
     , a.actual_increase_date
     , a.payment_id
     , a.business_code_name_en
FROM sahm_dwd.view_base_account_capital_journal_di_sahm AS a
LEFT OUTER JOIN sahm_dwd.view_base_money_account_basic_info_sahm AS b
ON b.base_money_account_id = a.base_money_account_id
LEFT OUTER JOIN (
                    SELECT sahm_dwd.view_distinct_adviser_account_owner_log_sahm.account_owner_id
                         , LAG(sahm_dwd.view_distinct_adviser_account_owner_log_sahm.end_adviser_account, 1, NULL)
                               OVER ( PARTITION BY sahm_dwd.view_distinct_adviser_account_owner_log_sahm.account_owner_id ORDER BY sahm_dwd.view_distinct_adviser_account_owner_log_sahm.operation_date ASC ) AS end_adviser_account
                         , sahm_dwd.view_distinct_adviser_account_owner_log_sahm.operation_date
                         , LAG(sahm_dwd.view_distinct_adviser_account_owner_log_sahm.operation_date, 1, 0)
                               OVER ( PARTITION BY sahm_dwd.view_distinct_adviser_account_owner_log_sahm.account_owner_id ORDER BY sahm_dwd.view_distinct_adviser_account_owner_log_sahm.operation_date ASC ) AS last_operater_date
                    FROM sahm_dwd.view_distinct_adviser_account_owner_log_sahm
                ) c
ON (c.account_owner_id = a.account_owner_id)
    AND ((
             a.balance_log_date > c.last_operater_date
             )
        AND (a.balance_log_date <= c.operation_date))
LEFT OUTER JOIN (
                    SELECT sahm_ods.ods_orionbroker_adviser_account_owner_log.account_owner_id
                         , sahm_ods.ods_orionbroker_adviser_account_owner_log.end_adviser_account
                         , sahm_ods.ods_orionbroker_adviser_account_owner_log.operation_date
                         , ROW_NUMBER() OVER ( PARTITION BY sahm_ods.ods_orionbroker_adviser_account_owner_log.account_owner_id ORDER BY sahm_ods.ods_orionbroker_adviser_account_owner_log.operation_date DESC ) AS num
                    FROM sahm_ods.ods_orionbroker_adviser_account_owner_log
                ) d
ON ((
        d.account_owner_id = a.account_owner_id
        )
    AND (a.balance_log_date > d.operation_date))
    AND (d.num = 1)
LEFT JOIN(
             SELECT deposit.id  AS id
                  , deposit.arrival_record_id
                  , REPLACE(parse_json(AES_DECRYPT(UNHEX(record.notify_info), 'korKDu4Fy@65N%I%')) -> '$.refNum', '\"',
                            '') AS ref_num
             FROM sahm_ods.ods_hs_crm_money_member_money_deposit deposit
             JOIN
             sahm_ods.ods_hs_crm_money_broker_bank_arrival_record record
             ON
                 deposit.arrival_record_id = record.id
             WHERE deposit.status = 2
               AND record.status = 2
         ) deposit
ON
    deposit.id = a.features_from_source_id
LEFT JOIN(
             SELECT witrdraw.id                AS id
                  , remittance.bank_ref_number AS ref_num
             FROM sahm_ods.ods_hs_crm_money_member_money_withdraw witrdraw
             JOIN
             sahm_ods.ods_hs_crm_money_remittance_info remittance
             ON
                 witrdraw.id = remittance.related_id
             WHERE witrdraw.status = 2
               AND remittance.status = 3
               AND remittance.related_type = 1
         ) withdraw
ON
    a.features_from_source_id = withdraw.id
LEFT JOIN(
             SELECT unclaim.id  AS id
                  , deposit.arrival_record_id
                  , REPLACE(parse_json(AES_DECRYPT(UNHEX(record.notify_info), 'korKDu4Fy@65N%I%')) -> '$.refNum', '\"',
                            '') AS ref_num
             FROM sahm_ods.ods_hs_crm_money_member_money_deposit deposit
             JOIN
             sahm_ods.ods_hs_crm_money_broker_bank_arrival_record record
             ON
                 deposit.arrival_record_id = record.id
             JOIN
             sahm_ods.ods_hs_crm_money_unclaim_transfer_record unclaim
             ON
                 unclaim.arrival_record_id = record.id
             WHERE deposit.status = 2
               AND record.status = 2
               AND unclaim.status = 3
         ) unclaim
ON
    unclaim.id = a.features_from_source_id
