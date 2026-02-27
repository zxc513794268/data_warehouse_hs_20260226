SELECT 
 id,
    task_id,
    member_id,
    sahm_id,
    call_status,
    call_detail,
    call_summary,
    call_owner,
    last_call_time,
    status,
    disabled_reason,
    batch_no,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_mas.call_task_item_info
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 