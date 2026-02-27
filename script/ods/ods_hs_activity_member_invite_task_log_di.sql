SELECT 
 id,
    member_id,
    member_role_type,
    activity_id,
    invitation_id,
    task_type,
    task_id,
    qualified,
    qualified_time,
    is_issuable_reward,
    ext,
    status,
    remark,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_activity.member_invite_task_log 
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 