SELECT 
 id,
    member_id,
    type,
    title,
    content,
    url,
    title_img,
    status,
    read_status,
    publish_time,
    biz_type,
    msg_task_id,
    event_log_id,
    created_date,
    remark,
    features,
    member_type,
    created_by,
    updated_by,
    updated_date 
 FROM  hs_msgcenter.internal_message_{curr_quarter}
 WHERE  (updated_date>='{{ ds }}')
  AND  \$CONDITIONS
  union all
SELECT
    id,
    member_id,
    type,
    title,
    content,
    url,
    title_img,
    status,
    read_status,
    publish_time,
    biz_type,
    msg_task_id,
    event_log_id,
    created_date,
    remark,
    features,
    member_type,
    created_by,
    updated_by,
    updated_date
FROM  hs_msgcenter.internal_message_{prev_quarter}
 WHERE   (updated_date>='{{ ds }}')
  AND  \$CONDITIONS 