SELECT 
 id,
    channel_name,
    sort,
    icon,
    parent_id,
    channel_path,
    hot_switch,
    stock_switch,
    flag_bit,
    flag_version,
    status,
    created_date,
    created_by,
    updated_date,
    updated_by 
 FROM  hs_cms.cms_channel_define
 WHERE  1=1
  AND  \$CONDITIONS 