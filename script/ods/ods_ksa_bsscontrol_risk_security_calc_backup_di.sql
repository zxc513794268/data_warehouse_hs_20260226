SELECT 
 id,
    balance_log_date,
    account_owner_id,
    base_money_account_id,
    money_type,
    market,
    security_code,
    corp_action_value,
    corp_action_init_margin,
    corp_action_mainten_margin,
    create_time,
    update_time,
    create_by,
    update_by 
 FROM  bsscontrol.risk_security_calc_backup
 WHERE  balance_log_date='{{ ds_nodash }}'
  AND  \$CONDITIONS 