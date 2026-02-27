SELECT 
 id,
    task_id,
    contract_no,
    order_id,
    side,
    auto,
    account_owner_id,
    asset_account_id,
    is_deleted,
    features,
    create_by,
    update_by,
    create_time,
    update_time 
 FROM  bss_misc.auto_trade_task_relation
 WHERE  1=1
  AND  \$CONDITIONS 