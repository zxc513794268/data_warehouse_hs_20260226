SELECT 
 id,
    notify_date,
    member_id,
    fund_account,
    related_id,
    market,
    currency_type,
    notify_type,
    notify_time,
    flag_bit,
    flag_version,
    features,
    features_version,
    remark,
    created_date,
    created_by,
    updated_date,
    updated_by 
 FROM  hs_risk_control.risk_notify
 WHERE (updated_date >= '{{ ds }}') 
 AND  \$CONDITIONS 