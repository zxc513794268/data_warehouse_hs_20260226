SELECT 
 id,
    member_id,
    sahm_id,
    tag_code,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_sns.sns_member_tag
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 