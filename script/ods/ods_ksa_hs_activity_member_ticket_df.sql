SELECT 
 id,
    activity_id,
    member_id,
    ticket_no,
    ticket_type,
    source_type,
    source_id,
    status,
    draw_batch_no,
    prize_status,
    prize_time,
    prize_level,
    reward_status,
    reward_time,
    remark,
    features,
    feature_version,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_activity.activity_member_ticket
 WHERE  1=1
  AND  \$CONDITIONS 