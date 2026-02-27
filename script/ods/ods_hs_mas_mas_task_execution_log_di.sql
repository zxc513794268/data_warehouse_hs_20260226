SELECT 
 id,
    mas_task_id,
    member_total,
    member_success_total,
    exec_status,
    exec_start_time,
    exec_finish_time,
    error_message,
    ext,
    remark,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_mas.mas_task_execution_log
 WHERE  created_time >= CONCAT('{{ ds }}', ' 00:00:00')
  AND created_time <= CONCAT('{{ ds }}', ' 23:59:59')
  AND  \$CONDITIONS 