SELECT 
 id,
    member_id,
    bank_type,
    master_account_no,
    account_name_en,
    account_name,
    fund_account,
    account_no,
    short_account_no,
    currency_bit,
    status,
    purpose_type,
    opened_time,
    created_by,
    created_date,
    updated_by,
    updated_date 
 FROM  hs_crm_money.sub_bank_account
 WHERE  (updated_date >= '{{ ds }}')
  AND  \$CONDITIONS 