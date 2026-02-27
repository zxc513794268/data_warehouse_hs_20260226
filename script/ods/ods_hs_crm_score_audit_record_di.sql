SELECT 
 id,
    member_id,
    name,
    english_name,
    status,
    review_stage,
    done_time,
    auditor,
    next_audit_time,
    init_level,
    level,
    source_id,
    source_type,
    source_sub_type,
    score_type,
    ext_json,
    created_date,
    created_by,
    updated_date,
    updated_by 
 FROM  hs_crm.score_audit_record
 WHERE (updated_date >= '{{ ds }}') 
 AND  \$CONDITIONS 