SELECT 
 id,
    round_id,
    member_id,
    activity_id,
    market_type,
    data_type,
    security_code,
    guess_option,
    bet_time,
    bet_result,
    status,
    created_time,
    created_by,
    updated_time,
    updated_by 
 FROM  hs_activity.member_bet_record
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 