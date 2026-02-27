SELECT 
 id,
    mission_set_id,
    mission_id,
    member_id,
    activity_id,
    qualified,
    qualified_time,
    not_qualified_code,
    achievable,
    is_issuable_reward,
    remark,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_activity_mission.member_mission_log
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 