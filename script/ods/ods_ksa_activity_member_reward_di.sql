SELECT 
 id,
    activity_id,
    member_id,
    reward_type,
    reward_ids,
    send_type,
    send_status,
    sent_time,
    source_type,
    source_id,
    remark,
    features,
    feature_version,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_activity.activity_member_reward
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 