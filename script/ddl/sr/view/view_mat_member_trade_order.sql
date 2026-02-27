CREATE MATERIALIZED VIEW `view_mat_member_trade_order` (`member_id`, `create_time_utc`, `market`, `id`, `account_owner_id`, `side`, `quantity`, `stock_type`, `price`, `product_type`)
DISTRIBUTED BY HASH(`member_id`, `create_time_utc`)
REFRESH ASYNC START("2024-08-27 13:36:00") EVERY(INTERVAL 10 SECOND)
PROPERTIES (
"replication_num" = "3",
"storage_medium" = "HDD"
)
AS SELECT `account`.`member_id`, `trade_order`.`create_time_utc`, `trade_order`.`market`, `trade_order`.`id`, `trade_order`.`account_owner_id`, `trade_order`.`side`, `trade_order`.`quantity`, `trade_order`.`stock_type`, `trade_order`.`price`, `option`.`product_type`
   FROM (SELECT `ods_bss_oms_us_trade_order`.`TRADE_DATE`, `ods_bss_oms_us_trade_order`.`ID`, `ods_bss_oms_us_trade_order`.`ACCOUNT_OWNER_ID`, `ods_bss_oms_us_trade_order`.`SIDE`, `ods_bss_oms_us_trade_order`.`CUMULATIVE_QUANTITY` AS `quantity`, `ods_bss_oms_us_trade_order`.`CREATE_TIME_UTC`, `ods_bss_oms_us_trade_order`.`SECURITY_TYPE` AS `stock_type`, `ods_bss_oms_us_trade_order`.`CUMULATIVE_AMOUNT` AS `price`, 4 AS `market`, `ods_bss_oms_us_trade_order`.`SYMBOL` AS `stock_code`
         FROM `sahm_ods`.`ods_bss_oms_us_trade_order`
         WHERE `ods_bss_oms_us_trade_order`.`ORDER_STATUS` != -99 UNION ALL SELECT `ods_bss_oms_stock_trade_order`.`TRADE_DATE`, `ods_bss_oms_stock_trade_order`.`ID`, `ods_bss_oms_stock_trade_order`.`ACCOUNT_OWNER_ID`, `ods_bss_oms_stock_trade_order`.`BUY_OR_SELL` AS `side`, `ods_bss_oms_stock_trade_order`.`SUCCESS_QUANTITY_SHARE` AS `quantity`, `ods_bss_oms_stock_trade_order`.`CREATE_TIME_UTC`, `ods_bss_oms_stock_trade_order`.`STOCK_TYPE`, `ods_bss_oms_stock_trade_order`.`SUCCESS_AMOUNT` AS `price`, 16 AS `market`, `ods_bss_oms_stock_trade_order`.`STOCK_CODE`
         FROM `sahm_ods`.`ods_bss_oms_stock_trade_order`
         WHERE `ods_bss_oms_stock_trade_order`.`ORDER_STATUS` != -99) trade_order LEFT OUTER JOIN (SELECT DISTINCT `ods_hs_cif_customer_fund_account`.`member_id`, `ods_hs_cif_customer_fund_account`.`bss_account`
                                                                                                   FROM `sahm_ods`.`ods_hs_cif_customer_fund_account`
                                                                                                   WHERE `ods_hs_cif_customer_fund_account`.`status` = 1) account ON `trade_order`.`account_owner_id` = `account`.`bss_account` LEFT OUTER JOIN (SELECT `ods_bss_isdbiz_us_option_info`.`OPTION_NAME` AS `stock_code`, `ods_bss_isdbiz_us_option_info`.`PRODUCT_TYPE`
                                                                                                                                                                                                                                                 FROM `sahm_ods`.`ods_bss_isdbiz_us_option_info`
                                                                                                                                                                                                                                                 WHERE `ods_bss_isdbiz_us_option_info`.`DELETE_FLAG` = 0) option ON `trade_order`.`stock_code` = `option`.`stock_code`;