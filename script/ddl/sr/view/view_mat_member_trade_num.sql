CREATE MATERIALIZED VIEW `view_mat_member_trade_num` (`member_id`, `account_owner_id`, `tradeNumForSA`, `tradeNumForUS`)
DISTRIBUTED BY HASH(`member_id`, `account_owner_id`) BUCKETS 3
REFRESH ASYNC START("2024-08-27 10:20:00") EVERY(INTERVAL 10 SECOND)
PROPERTIES (
"replication_num" = "3",
"storage_medium" = "HDD"
)
AS SELECT `account`.`member_id`, `entrust`.`ACCOUNT_OWNER_ID`, `entrust`.`tradeNumForSA`, `entrust`.`tradeNumForUS`
   FROM (SELECT CASE WHEN (`sa`.`ACCOUNT_OWNER_ID` IS NOT NULL) THEN `sa`.`ACCOUNT_OWNER_ID` ELSE `us`.`ACCOUNT_OWNER_ID` END AS `ACCOUNT_OWNER_ID`, CASE WHEN (`sa`.`num` IS NULL) THEN 0 ELSE `sa`.`num` END AS `tradeNumForSA`, CASE WHEN (`us`.`num` IS NULL) THEN 0 ELSE `us`.`num` END AS `tradeNumForUS`
         FROM (SELECT `ods_bss_oms_stock_success_entrust`.`ACCOUNT_OWNER_ID`, count(DISTINCT `ods_bss_oms_stock_success_entrust`.`ENTRUST_ID`) AS `num`
               FROM `sahm_ods`.`ods_bss_oms_stock_success_entrust`
               WHERE `ods_bss_oms_stock_success_entrust`.`STATUS` != -99
               GROUP BY `ods_bss_oms_stock_success_entrust`.`ACCOUNT_OWNER_ID`) sa FULL OUTER JOIN (SELECT `ods_bss_oms_us_trade_success_entrust`.`ACCOUNT_OWNER_ID`, count(DISTINCT `ods_bss_oms_us_trade_success_entrust`.`ENTRUST_ID`) AS `num`
                                                                                                    FROM `sahm_ods`.`ods_bss_oms_us_trade_success_entrust`
                                                                                                    WHERE `ods_bss_oms_us_trade_success_entrust`.`STATUS` != -99
                                                                                                    GROUP BY `ods_bss_oms_us_trade_success_entrust`.`ACCOUNT_OWNER_ID`) us ON `sa`.`ACCOUNT_OWNER_ID` = `us`.`ACCOUNT_OWNER_ID`) entrust LEFT OUTER JOIN (SELECT DISTINCT `ods_hs_cif_customer_fund_account`.`member_id`, `ods_hs_cif_customer_fund_account`.`bss_account`
                                                                                                                                                                                                                                                          FROM `sahm_ods`.`ods_hs_cif_customer_fund_account`
                                                                                                                                                                                                                                                          WHERE `ods_hs_cif_customer_fund_account`.`status` = 1) account ON `entrust`.`ACCOUNT_OWNER_ID` = `account`.`bss_account`;