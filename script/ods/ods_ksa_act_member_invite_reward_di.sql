SELECT 
 id,
    member_id,
    member_role_type,
    activity_id,
    invitation_id,
    task_id,
    task_log_id,
    gift_code,
    send_type,
    send_status,
    sent_time,
    expire_time,
    cancelled,
    cancelled_time,
    remark,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_activity.member_invite_reward
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 