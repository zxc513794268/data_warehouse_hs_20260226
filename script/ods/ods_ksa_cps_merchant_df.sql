SELECT 
 id,
    name,
    phone,
    email,
    kol_inviter_id,
    channel_org_id,
    rule_type,
    account_manager,
    settlement_type,
    paid_category,
    paid_mode,
    status,
    deleted,
    remark,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cps.merchant
 WHERE  1=1
  AND  \$CONDITIONS 