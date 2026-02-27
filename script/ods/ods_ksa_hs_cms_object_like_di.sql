SELECT 
 id,
    member_id,
    object_id,
    object_type,
    like_type,
    origin,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_cms.object_like
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 