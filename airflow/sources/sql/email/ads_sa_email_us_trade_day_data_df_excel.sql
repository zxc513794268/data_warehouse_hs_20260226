SELECT  trade_date                                      AS `交易日期`
       ,stock_trade_pnum                                AS `股票交易人数`
       ,stock_trade_cnt                                 AS `股票交易笔数`
       ,stock_trade_share                               AS `股票交易股数`
       ,money_format(stock_trade_balance)               AS `股票交易金额`
       ,option_trade_pnum                               AS `期权交易人数`
       ,option_trade_cnt                                AS `期权交易笔数`
       ,option_trade_share                              AS `期权交易张数`
       ,money_format(option_trade_balance)              AS `期权交易金额`
       ,trade_pnum                                      AS `当日总交易人数`
       ,stock_trade_cnt + option_trade_cnt              AS `当日总交易笔数`
       ,money_format(stock_trade_balance + option_trade_balance)      AS `当日总交易金额`
       ,money_format(cast(commission as decimal(32,9)))       AS `当日佣金`
       ,total_stock_trade_pnum                          AS `累计股票交易人数`
       ,total_stock_trade_share                         AS `累计股票交易股数`
       ,money_format(total_stock_trade_balance)         AS `累计股票交易金额`
       ,total_option_trade_pnum                         AS `累计期权交易人数`
       ,total_option_trade_share                        AS `累计期权交易张数`
       ,money_format(total_option_trade_balance)        AS `累计期权交易金额`
       ,money_format(cast(total_income as decimal(32,9)))     AS `截至当日累计佣金收入`
FROM sahm_ads.view_ads_sa_email_us_trade_day_data_df
ORDER BY trade_date DESC