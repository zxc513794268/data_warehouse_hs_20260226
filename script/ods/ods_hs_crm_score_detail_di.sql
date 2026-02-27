SELECT 
 id,
    audit_id,
    member_id,
    rule_id,
    version,
    data_form,
    score,
    score_form,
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
 FROM  hs_crm.score_detail
 WHERE  (updated_date >= '{{ ds }}')
  AND  \$CONDITIONS 