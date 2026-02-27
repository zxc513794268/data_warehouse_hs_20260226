SELECT 
 id,
    member_id,
    oper_type,
    ip,
    ip_info,
    created_date,
    flag_bit,
    flag_version,
    features,
    features_version,
    sell_client,
    sell_channel,
    client_version 
 FROM  hs_userinfo.member_oper_log_{curr_quarter}
 WHERE  (created_date >= CONCAT('{{ ds }}', ' 00:00:00')
  AND created_date <= CONCAT('{{ ds }}', ' 23:59:59'))
  AND  \$CONDITIONS 