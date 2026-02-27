SELECT 
 id,
    e,
    ins,
    s,
    hd52,
    ld52,
    ytdp,
    at7d,
    at30d,
    av7d,
    av30d,
    h52,
    l52,
    mcap,
    per,
    eps,
    oss,
    bt,
    ma50d,
    ma200d,
    cfr7,
    ltp,
    av5d,
    at5d,
    create_time 
 FROM  hq_saudi_mubasher_fin.saudi_market_data
 WHERE  1=1
  AND  \$CONDITIONS 