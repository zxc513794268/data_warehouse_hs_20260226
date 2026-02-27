SELECT 
 id,
    name,
    mission_biz_type,
    status,
    audit_status,
    is_deleted,
    activity_id,
    audit_reject_reason,
    auditor,
    audited_time,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_activity_mission.mission_set
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 