SELECT 
 id,
    security_code,
    data_type,
    hq_type,
    instrument_type,
    sub_type,
    market_type,
    name,
    name_td,
    name_en,
    name_local,
    trade_name_en,
    trade_name_local,
    code_local,
    expire_date,
    delisting_date,
    listing_date,
    lot_size,
    isin,
    valid_status,
    currency,
    created_time,
    updated_time 
 FROM  hq_general.security_definition
 WHERE  1=1
  AND  \$CONDITIONS 