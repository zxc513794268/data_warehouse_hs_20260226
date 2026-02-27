SELECT 
 id,
    name,
    name_i18n,
    short_name,
    alpha2_code,
    alpha3_code,
   \`numeric\`,
    tel_code,
    tel_code_zf,
    tel_code_show,
    tel_number_bit,
    aml_code,
    display_no,
    status,
    created_by,
    created_time,
    updated_by,
    updated_time,
    common_status,
    kh_show 
 FROM  hs_dict.dict_country
 WHERE  1=1
  AND  \$CONDITIONS 
