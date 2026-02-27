SELECT 
 id,
    occur_date,
    member_id,
    bss_account,
    fund_account,
    market,
    currency,
    risk_level,
    risk_ratio,
    risk_detail,
    remark,
    status,
    features,
    features_version,
    flag_bit,
    flag_version,
    created_by,
    created_date,
    updated_by,
    updated_date 
 FROM  hs_risk_control.risk_info
 WHERE  1=1
  AND  \$CONDITIONS 