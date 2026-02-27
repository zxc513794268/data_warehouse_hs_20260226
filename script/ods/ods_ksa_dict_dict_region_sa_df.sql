SELECT 
 id,
    parent_id,
    level_type,
    code,
    name,
    name_i18n,
    zip_code,
    deleted,
    remark,
    created_by,
    updated_by,
    created_time,
    updated_time 
 FROM  hs_dict.dict_region_sa
 WHERE  1=1
  AND  \$CONDITIONS 