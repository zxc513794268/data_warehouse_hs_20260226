SELECT 
 id,
    entry_catalog,
    entry_catalog_code,
    entry_key,
    entry_value,
    entry_modifiable,
    entry_data_type,
    entry_chinese_simplified,
    entry_chinese_traditional,
    entry_english,
    entry_sub_catalog,
    status,
    flag_bit,
    features,
    create_time_utc,
    update_time_utc,
    entry_local_lang,
    entry_market_code,
    entry_remarks,
    bitwise_flag,
    operator_id,
    operator_name,
    active 
 FROM  bss_misc.sys_dict_entry
 WHERE  1=1
  AND  \$CONDITIONS 