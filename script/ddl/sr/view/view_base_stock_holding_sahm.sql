CREATE VIEW view_base_stock_holding_sahm (
                                          id,
                                          account_owner_id COMMENT "客户号",
                                          asset_account_id COMMENT "资产号",
                                          stock_id COMMENT "股票id",
                                          stock_code COMMENT "股票代码",
                                          market COMMENT "市场",
                                          stock_type COMMENT "股票类型",
                                          current_share COMMENT "当前持股数量",
                                          holding_balance_share COMMENT "已交收数量",
                                          need_settle_in_from_party COMMENT "未交收数量",
                                          today_trade_buy_share COMMENT "当日买入数量",
                                          today_trade_sell_share COMMENT "当日卖出数量",
                                          law_freeze_balance_share COMMENT "法务冻结数量",
                                          other_freeze_balance_share COMMENT "非交易冻结数量",
                                          custodian_id COMMENT "托管商id",
                                          trade_platform COMMENT "交易平台",
                                          inflated_share COMMENT "虚增虚减",
                                          money_type COMMENT "币种",
                                          position_status COMMENT "头寸状态" ,
                                          LONG_PRE_OPEN_SHARE comment '做多预开仓数量',
                                          SHORT_PRE_OPEN_SHARE comment '做空预开仓数量',
                                          SETTLING_SHARE comment "交收中"
    ) AS SELECT
             concat(a.market,a.id ) AS id,
             a.account_owner_id,
             a.asset_account_id,
             a.stock_id,
             a.stock_code,
             a.market,
             a.stock_type,
             a.current_share,
             a.holding_balance_share,
             a.need_settle_in_from_party AS nedd_settle_in_from_party,
             a.today_trade_buy_share,
             a.today_trade_sell_share,
             a.law_freeze_balance_share,
             a.other_freeze_balance_share,
             a.custodian_id,
             a.trade_platform,
             a.inflated_share,
             a.money_type,
             a.position_status,
             a.LONG_PRE_OPEN_SHARE,
             a.SHORT_PRE_OPEN_SHARE, 0 as SETTLING_SHARE
         FROM
             sahm_ods.ods_bss_assetbiz_stock_holding AS a
         WHERE
             (a.market = 1 OR  a.market = 8 )
           AND (a.status != - 99 )
         UNION ALL
         SELECT
             concat( 2, b.id ) AS id,
             b.account_owner_id,
             b.asset_account_id,
             b.security_id AS stock_id,
             b.symbol AS stock_code,
             2 AS market,
             b.security_type AS stock_type,
             b.current_share,
             b.holding_balance_share,
             b.need_settle_in_from_party,
             b.today_trade_buy_share,
             b.today_trade_sell_share,
             b.law_freeze_balance_share,
             b.other_freeze_balance_share,
             b.custodian_id,
             'TFS' AS trade_platform,
             b.inflated_share,
             b.currency AS money_type,
             b.position_status,
             b.LONG_PRE_OPEN_SHARE,
             b.SHORT_PRE_OPEN_SHARE,b.SETTLING_SHARE
         FROM
             sahm_ods.ods_bss_assetbiz_us_holding AS b
         WHERE
             b.status != - 99;