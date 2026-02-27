SELECT 
 id,
    scene_code,
    member_id,
    sign_date,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_activity.member_sign_record
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 