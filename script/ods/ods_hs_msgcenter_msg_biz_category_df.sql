SELECT 
 id,
    name_en,
    name_ar,
    pref_type,
    msg_module,
    blockable_type,
    display_no,
    created_time,
    created_by,
    updated_time,
    updated_by,
    type 
 FROM  hs_msgcenter.msg_biz_category
 WHERE  1=1
  AND  \$CONDITIONS 