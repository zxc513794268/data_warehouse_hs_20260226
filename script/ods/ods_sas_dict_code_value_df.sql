SELECT 
 id,
    region,
    app,
    'group',
    collection,
    code,
    value,
    ext,
    remark,
    display_no,
    deleted,
    created_by,
    created_time,
    updated_by,
    updated_time 
 FROM  hs_dict.code_value
 WHERE  1=1
  AND  \$CONDITIONS 