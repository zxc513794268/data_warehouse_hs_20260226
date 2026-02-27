SELECT COALESCE(sahm_id, '')                   AS `sahm id`
     , account_owner_id                        AS `client id`
     , COALESCE(client_name, '')               AS `client name`
     , murabaha_asset_account                  AS `margin account`
     , inverstor_id                            AS `inverstor id`
     , COALESCE(csd_account, '')               AS `csd account`
     , contract_type                           AS `contract type`
     , murabaha_contract_no                    AS `margin contract`
     , funds_margin_source                     AS `funds margin source`
     , margin_status                           AS `contract status`
     , margin_start_date                       AS `contract start date`
     , contract_date                           AS `contract date`
     , margin_end_date                         AS `contract end date`
     , CONCAT(ROUND(interest * 100, 0), '%')   AS `interest(%)`
     , currency                                AS `currency`
     , FORMAT_NUMBER(facility_limit_amount, 2) AS `facility limit amount/contract amount`
     , FORMAT_NUMBER(profit_interest_fee, 2)   AS `profit interest fee`
     , account_opening_date                    AS `account opening date`
     , transaction_reference                   AS `transaction reference`
     , d_w                                     AS `d/w`
     , transaction_type                        AS `transaction type`
     , transaction_date                        AS `transaction date`
     , total_amount_paid                       AS `total amount paid`
     , narrative                               AS `narrative`
     , input_person                            AS `input person`
     , bank_name                               AS `bank name`
     , bank_account                            AS `bank account`
FROM sahm_ads.ads_sa_bss_report_mutual_fund_investing_di
WHERE ds = '{{ ds }}'
ORDER BY murabaha_contract_no
       , order_col
       , money_account_balance_log_id