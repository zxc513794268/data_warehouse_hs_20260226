SELECT 
 id,
    member_id,
    invited_biz,
    invited_time,
    code_type,
    code,
    code_channel,
    deleted,
    remark,
    sell_client,
    sell_channel,
    features,
    features_version,
    created_by,
    created_time,
    updated_by,
    updated_time,
    invited_biz_market 
 FROM  hs_activity.member_invited_record
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 