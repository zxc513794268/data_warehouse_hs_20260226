SELECT 
 id,
    bank_type,
    region_code,
    bank_name_en,
    bank_name,
    status,
    bic_code,
    swift_code,
    bank_logo,
    features,
    features_version,
    order_no,
    created_by,
    created_date,
    updated_by,
    updated_date 
 FROM  hs_crm_money.bank_info
 WHERE  1=1
  AND  \$CONDITIONS 