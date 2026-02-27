SELECT 
 id,
    member_id,
    node_type,
    node_time,
    node_channel,
    channel_type,
    channel_ad,
    channel_id,
    attribution_type,
    attribution_time,
    registration_time,
    remark,
    features,
    features_version,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cps.member_attribution_node
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 