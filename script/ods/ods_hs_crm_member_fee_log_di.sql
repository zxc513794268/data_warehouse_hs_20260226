SELECT 
 id,
    batch_no,
    member_id,
    market_type,
    fund_account,
    fee_code,
    fee_type,
    asset_type,
    prev_fee_strategy,
    fee_strategy,
    effective_date,
    expiration_date,
    features,
    features_version,
    status,
    last_changed_count,
    sell_channel,
    sell_client,
    apply_source,
    created_by,
    created_date,
    updated_by,
    update_date,
    flag_bit,
    flag_version 
 FROM  hs_crm.member_fee_log
 WHERE (update_date >= '{{ ds }}') 
 AND  \$CONDITIONS 