SELECT 
 id,
    member_id,
    content_type,
    content_id,
    content_info,
    redirect_config,
    deleted,
    features,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_sns.sns_member_favorite
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 