SELECT 
 id,
    member_id,
    gift_source_type,
    gift_source_id,
    mission_id,
    mission_set_id,
    member_mission_log_id,
    activity_id,
    send_type,
    audit_status,
    audit_reject_reason,
    take_status,
    auditor,
    audited_time,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_activity_mission.member_mission_award
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 