SELECT 
 id,
    biz_code,
    biz_code_type,
    biz_data_type,
    name_gb,
    name_gccs,
    english_name,
    biz_data_category,
    status,
    report_no,
    features,
    features_version,
    created_by,
    created_date,
    updated_by,
    updated_date 
 FROM  hs_report.report_include_biz_code
 WHERE  1=1
  AND  \$CONDITIONS 