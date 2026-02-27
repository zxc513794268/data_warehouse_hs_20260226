CREATE VIEW `view_stock_holding_summary_sahm` (
                                               `account_owner_id` COMMENT "客户账户",
                                               `stock_code` COMMENT "股票代码",
                                               `account_category` COMMENT "账户类别",
                                               `market` COMMENT "市场",
                                               `currency` COMMENT "币种",
                                               `current_share` COMMENT "持股数量",
                                               `holding` COMMENT "已交收数量",
                                               `underdue` COMMENT "未交收数量",
                                               `net_holding` COMMENT "账面数量",
                                               `unavailability` COMMENT "不可用数量",
                                               `available` COMMENT "可用数量",
                                               `statement_category` COMMENT "结算方式",
                                               `account_status` COMMENT "账户状态",
                                               `shortable` COMMENT "可沽空"
    ) AS SELECT
             `sahm_dwd`.`a`.`account_owner_id`,
             `sahm_dwd`.`a`.`stock_code`,
             `sahm_dwd`.`b`.`money_account_category` AS `account_categroy`,
             `sahm_dwd`.`a`.`market`,
             CASE

                 WHEN ( `sahm_dwd`.`a`.`money_type` = 1 ) THEN
                     'CNY'
                 WHEN ( `sahm_dwd`.`a`.`money_type` = 2 ) THEN
                     'HKD'
                 WHEN ( `sahm_dwd`.`a`.`money_type` = 4 ) THEN
                     'USD'
                 WHEN ( `sahm_dwd`.`a`.`money_type` = 8 ) THEN
                     'SGD'
                 WHEN ( `sahm_dwd`.`a`.`money_type` = 16 ) THEN
                     'MYR'
                 WHEN ( `sahm_dwd`.`a`.`money_type` = 32 ) THEN
                     'SAR'
                 END AS `currency`,
             COALESCE ( `sahm_dwd`.`a`.`current_share`, 0 ) AS `current_share`,
             COALESCE ( `sahm_dwd`.`a`.`holding`, 0 ) AS `holding`,
             `sahm_dwd`.`a`.`underdue`,
             `sahm_dwd`.`a`.`net_holding`,
             CASE

                 WHEN ( `sahm_dwd`.`a`.`position_status` = 2 ) THEN
                     0
                 WHEN ((
                           `sahm_dwd`.`a`.`position_status` != 2
                           )
                     AND ( `sahm_dwd`.`b`.`account_status` = 2 )) THEN
                     ((((
                            `sahm_dwd`.`a`.`holding` + `sahm_dwd`.`a`.`underdue`
                            ) + `sahm_dwd`.`a`.`today_trade_buy_share`
                           ) - `sahm_dwd`.`a`.`today_trade_sell_share`
                          ) + `sahm_dwd`.`a`.`settling_share`
                         )
                 WHEN ((
                           `sahm_dwd`.`a`.`position_status` != 2
                           )
                     AND ( `sahm_dwd`.`b`.`account_status` != 2 )) THEN
                     (( `sahm_dwd`.`a`.`law_freeze_balance_share` + `sahm_dwd`.`a`.`other_freeze_balance_share` ) - `sahm_dwd`.`a`.`inflated_share` )
                 END AS `unavailability`,
             CASE

                 WHEN ( `sahm_dwd`.`b`.`account_status` = 2 ) THEN
                     0
                 WHEN ((
                           `sahm_dwd`.`b`.`account_status` != 2
                           )
                     AND ( `sahm_dwd`.`a`.`position_status` != 2 )) THEN
                     (((((((
                               `sahm_dwd`.`a`.`holding` + `sahm_dwd`.`a`.`underdue`
                               ) + `sahm_dwd`.`a`.`today_trade_buy_share`
                              ) + `sahm_dwd`.`a`.`inflated_share`
                             ) - `sahm_dwd`.`a`.`law_freeze_balance_share`
                            ) - `sahm_dwd`.`a`.`other_freeze_balance_share`
                           ) - `sahm_dwd`.`a`.`today_trade_sell_share`
                          ) + `sahm_dwd`.`a`.`settling_share`
                         )
                 WHEN ((
                           `sahm_dwd`.`b`.`account_status` != 2
                           )
                     AND ( `sahm_dwd`.`a`.`position_status` = 2 )) THEN
                     (((((
                             `sahm_dwd`.`a`.`holding` + `sahm_dwd`.`a`.`underdue`
                             ) + `sahm_dwd`.`a`.`today_trade_buy_share`
                            ) + `sahm_dwd`.`a`.`inflated_share`
                           ) - `sahm_dwd`.`a`.`today_trade_sell_share`
                          ) + `sahm_dwd`.`a`.`settling_share`
                         )
                 END AS `available`,
             `sahm_dwd`.`b`.`statement_category`,
             `sahm_dwd`.`b`.`account_status`,
             `sahm_dwd`.`a`.`shortable`
         FROM
             `sahm_dwd`.`view_stock_holding_sahm` AS `a`
                 LEFT OUTER JOIN `sahm_dwd`.`view_account_basic_info_sahm` AS `b` ON `sahm_dwd`.`b`.`asset_account_id` = `sahm_dwd`.`a`.`asset_account_id`;