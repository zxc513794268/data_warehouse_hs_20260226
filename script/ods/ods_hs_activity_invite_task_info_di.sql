SELECT 
 id,
    activity_id,
    name,
    biz_type,
    order_no,
    task_limit_config,
    status,
    remark,
    created_by,
    created_time,
    updated_by,
    updated_time,
    task_rule_id 
 FROM  hs_activity.invite_task_info
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 