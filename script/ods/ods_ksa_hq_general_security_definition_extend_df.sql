SELECT 
 fid,
    security_code,
    data_type,
    security_src_code,
    parent_src_code,
    cn_spell,
    cn_spell_abbr,
    code_alias,
    bond_type,
    common_name1,
    common_name2,
    search_text_en,
    search_text_local,
    created_time,
    updated_time,
    shariah_flag,
    purification 
 FROM  hq_general.security_definition_extend
 WHERE  1=1
  AND  \$CONDITIONS 