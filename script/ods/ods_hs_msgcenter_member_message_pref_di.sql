SELECT 
 id,
    member_id,
    pref_type,
    pref_value,
    create_time,
    update_time,
    created_by,
    updated_by 
 FROM  hs_msgcenter.member_message_pref
 WHERE  (update_time >= '{{ ds }}')
  AND  \$CONDITIONS 