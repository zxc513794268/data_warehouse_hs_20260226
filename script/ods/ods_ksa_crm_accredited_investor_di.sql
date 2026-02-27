SELECT 
 id,
    member_id,
    start_time,
    end_time,
    status,
    features,
    features_version,
    updated_by,
    updated_time,
    created_by,
    created_time,
    investor_type,
    remark,
    introducer 
 FROM  hs_crm.accredited_investor
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 