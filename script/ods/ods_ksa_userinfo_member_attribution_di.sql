SELECT 
 id,
    member_id,
    channel_type,
    channel_ad,
    channel_id,
    deleted,
    remark,
    attribution_time,
    features,
    features_version,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cps.member_attribution
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 