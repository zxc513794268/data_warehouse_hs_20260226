SELECT 
 id,
    bank_name,
    bank_name_en,
    bank_type,
    bank_info_id,
    account_no,
    account_name,
    bank_bic,
    currency_bit,
    security_bank_code,
    flag_bit,
    flag_version,
    features,
    features_version,
    status,
    remark,
    updated_by,
    updated_date,
    created_by,
    created_date,
    order_no 
 FROM  hs_crm_money.broker_bank_card
 WHERE  1=1
  AND  \$CONDITIONS 