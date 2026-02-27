SELECT 
 id,
    apply_id,
    member_id,
    bank_info_id,
    bank_name,
    branch_name,
    currency,
    acount_name,
    acount_no,
    created_by,
    created_time,
    updated_by,
    updated_time,
    bic_code 
 FROM  hs_kh.account_apply_bank_info
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 