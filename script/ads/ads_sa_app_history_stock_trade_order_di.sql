-- # *************************************************************************************************
-- # 程序名称 : sahm_ads.ads_sa_app_history_stock_trade_order_di 同步脚本
-- # 程序版本 : V1.00
-- # 功能描述 : ads层开发脚本
-- # 执行命令 :
-- # 参数描述 :
-- #
-- # 数据来源 :
-- # sahm_dwd.dwd_sas_trd_us_trade_order_df -- 美股交易订单表
-- # sahm_dwd.dwd_sas_trd_stock_trade_order_df -- 沙股交易订单表
-- # sahm_dwd.dwd_sas_var_security_basic_info_di -- 证券基本信息表
-- # 需求地址：https://wiki.hszq8.com/pages/viewpage.action?pageId=19530658
-- # 变更日志 ：
-- #**************************************************************************************************

SET hivevar:v_start_date = ${start_date};
-- 美股
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_us_tmp0101;
CREATE TABLE tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_us_tmp0101 STORED AS PARQUET AS
SELECT DATE_FORMAT(t1.entrust_time_us, 'yyyy-MM-dd')             AS init_date
     , t1.account_owner_id
     , SUBSTR(t1.asset_account_id, 2, 9)                         AS asset_account_id
     , '2'                                                       AS market
     , t1.stock_code
     , t1.stock_name
     , t1.side                                                   AS entrust_side
     , CASE
           WHEN t1.sys_process_status IN (56, 16) AND CAST(t1.cumulative_quantity AS decimal) > 0 AND
                CAST(t1.cumulative_quantity AS decimal) < CAST(t1.quantity AS decimal) THEN 12
           WHEN t1.sys_process_status IN (56, 16) AND (CAST(t1.cumulative_quantity AS decimal) <= 0 OR
                                                       CAST(t1.cumulative_quantity AS decimal) >=
                                                       CAST(t1.quantity AS decimal)) THEN 7
           WHEN t1.cancel_entrust_id <> 0 AND t1.trade_status <> 2 AND CAST(t1.flag_bit AS int) & 1 = 1 THEN 10
           WHEN t1.cancel_entrust_id <> 0 AND t1.trade_status <> 2 AND CAST(t1.flag_bit AS int) & 1 <> 1 THEN 5
           WHEN t1.cancel_entrust_id <> 0 AND t1.trade_status = 2 AND CAST(t1.flag_bit AS int) & 1 <> 1 THEN 6
           WHEN t1.cancel_entrust_id <> 0 AND t1.trade_status = 2 AND CAST(t1.flag_bit AS int) & 1 = 1 THEN 11
           WHEN t1.entrust_id_on_road <> 0 AND t1.local_order_type = 14 AND CAST(t1.flag_bit AS int) & 1 = 1 THEN 16
           WHEN t1.entrust_id_on_road <> 0 AND t1.local_order_type = 14 AND CAST(t1.flag_bit AS int) & 1 <> 1 THEN 3
           WHEN t1.entrust_id_on_road <> 0 AND t1.local_order_type <> 14 AND t1.trade_status = 2 AND
                CAST(t1.flag_bit AS int) & 1 <> 1 THEN 9
           WHEN t1.entrust_id_on_road <> 0 AND t1.local_order_type <> 14 AND t1.trade_status = 2 AND
                CAST(t1.flag_bit AS int) & 1 = 1 THEN 14
           WHEN t1.entrust_id_on_road <> 0 AND t1.local_order_type <> 14 AND t1.trade_status <> 2 AND
                CAST(t1.flag_bit AS int) & 1 = 1 THEN 13
           WHEN t1.entrust_id_on_road <> 0 AND t1.local_order_type <> 14 AND t1.trade_status <> 2 AND
                CAST(t1.flag_bit AS int) & 1 <> 1 THEN 8
           WHEN t1.trade_status IN (44, 46, 50) AND CAST(t1.flag_bit AS int) & 1 <> 1 THEN 3
           WHEN t1.trade_status IN (44, 46, 50) AND CAST(t1.flag_bit AS int) & 1 = 1 THEN 16
           WHEN t1.trade_status = 2 THEN 1
           WHEN t1.trade_status = 1 THEN 2
           WHEN t1.trade_status = 14 THEN 3
           WHEN t1.trade_status = 22 THEN 4
           WHEN t1.trade_status = 26 THEN 7
           WHEN t1.trade_status = 28 THEN 12
           WHEN t1.trade_status = 38 THEN 15
           WHEN t1.trade_status = 16 THEN 16
           WHEN t1.trade_status = 20 THEN 17
           WHEN t1.trade_status = 39 THEN 19
           ELSE 0
    END                                                          AS trade_status
     , entrust_date_us                                           AS entrust_date
     , DATE_FORMAT(t1.entrust_time_us, 'yyyy-MM-dd HH:mm:ss')    AS entrust_time --委托时间
     , t1.QUANTITY                                               AS entrust_quantity
     , t1.PRICE                                                  AS entrust_price
     , t1.CUMULATIVE_QUANTITY                                    AS trade_quantity
     , t1.AVERAGE_PRICE                                          AS trade_price
     , t1.CUMULATIVE_AMOUNT                                      AS success_amount
     , DATE_FORMAT(t1.trade_date, 'yyyyMMdd')                    AS trade_date
     , t1.stock_TYPE
     , t1.local_order_type                                       AS price_entrust_limit
     , INT('')                                                   AS time_in_force
     , INT('')                                                   AS expire_day
     , t2.arabic_name
     , t2.arabic_abbr_name
     , DATE_FORMAT(`current_timestamp`(), 'yyyy-MM-dd HH:mm:ss') AS created_time
     , DATE_FORMAT(`current_timestamp`(), 'yyyy-MM-dd HH:mm:ss') AS updated_time
     , DATE_FORMAT(t1.trade_date, 'yyyy-MM-dd HH:mm:ss')         AS transact_time
     , t1.id                                                     AS order_id
     , NVL(GET_JSON_OBJECT(t1.features, '$.displaySize'), 0)     AS display_size
     , NVL(GET_JSON_OBJECT(t1.features, '$.contractSize'), 1)    AS contract_size
     , ''                                                        AS expire_date
     , t1.trade_platform
     , get_json_object(t1.features,'$.rejectCode') as reject_code
     , get_json_object(t1.features,'$.rejectParam') as reject_param
     , trade_date                                                AS ds
FROM (SELECT *
           , FROM_UTC_TIMESTAMP(TO_UTC_TIMESTAMP(entrust_time, 'Asia/Riyadh'), 'America/New_York') AS entrust_time_us
           , DATE_FORMAT(FROM_UTC_TIMESTAMP(TO_UTC_TIMESTAMP(entrust_time, 'Asia/Riyadh'), 'America/New_York'),
                         'yyyyMMdd')                                                               AS entrust_date_us
      FROM sahm_dwd.dwd_sas_trd_us_trade_order_df) t1 --沙特时区的交易日期分区
         LEFT JOIN (select * from sahm_dwd.dwd_sas_var_security_basic_info_di where ds='${v_start_date}') t2 ON t1.stock_id = t2.id;


-- 沙股
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_sa_tmp0102;
CREATE TABLE tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_sa_tmp0102 STORED AS PARQUET AS
SELECT DATE_FORMAT(t1.entrust_time, 'yyyy-MM-dd')                AS init_date
     , t1.account_owner_id
     , SUBSTR(t1.asset_account_id, 2, 9)                         AS asset_account_id
     , STRING(t1.market)                                         AS market
     , t1.stock_code
     , t1.stock_name
     , t1.buy_or_sell                                            AS entrust_side
     ,t1.sys_process_status
     , CASE
           WHEN t1.sys_process_status IN (56, 16) AND CAST(t1.success_quantity_share AS decimal) > 0 AND
                CAST(t1.success_quantity_share AS decimal) < CAST(t1.quantity_share AS decimal) THEN 12
           WHEN t1.sys_process_status IN (56, 16) AND (CAST(t1.success_quantity_share AS decimal) <= 0 OR
                                                       CAST(t1.success_quantity_share AS decimal) >=
                                                       CAST(t1.quantity_share AS decimal)) THEN 7
           WHEN t1.cancel_entrust_id <> 0 AND t1.trade_status <> 2 AND CAST(t1.flag_bit AS int) & 1 = 1 THEN 10
           WHEN t1.cancel_entrust_id <> 0 AND t1.trade_status <> 2 AND CAST(t1.flag_bit AS int) & 1 <> 1 THEN 5
           WHEN t1.cancel_entrust_id <> 0 AND t1.trade_status = 2 AND CAST(t1.flag_bit AS int) & 1 <> 1 THEN 6
           WHEN t1.cancel_entrust_id <> 0 AND t1.trade_status = 2 AND CAST(t1.flag_bit AS int) & 1 = 1 THEN 11
           WHEN t1.entrust_id_on_road <> 0 AND t1.price_entrust_limit = 14 AND CAST(t1.flag_bit AS int) & 1 = 1 THEN 16
           WHEN t1.entrust_id_on_road <> 0 AND t1.price_entrust_limit = 14 AND CAST(t1.flag_bit AS int) & 1 <> 1 THEN 3
           WHEN t1.entrust_id_on_road <> 0 AND t1.price_entrust_limit <> 14 AND t1.trade_status = 2 AND
                CAST(t1.flag_bit AS int) & 1 <> 1 THEN 9
           WHEN t1.entrust_id_on_road <> 0 AND t1.price_entrust_limit <> 14 AND t1.trade_status = 2 AND
                CAST(t1.flag_bit AS int) & 1 = 1 THEN 14
           WHEN t1.entrust_id_on_road <> 0 AND t1.price_entrust_limit <> 14 AND t1.trade_status <> 2 AND
                CAST(t1.flag_bit AS int) & 1 = 1 THEN 13
           WHEN t1.entrust_id_on_road <> 0 AND t1.price_entrust_limit <> 14 AND t1.trade_status <> 2 AND
                CAST(t1.flag_bit AS int) & 1 <> 1 THEN 8
           WHEN t1.trade_status IN (44, 46, 50) AND CAST(t1.flag_bit AS int) & 1 <> 1 THEN 3
           WHEN t1.trade_status IN (44, 46, 50) AND CAST(t1.flag_bit AS int) & 1 = 1 THEN 16
           WHEN t1.trade_status = 2 THEN 1
           WHEN t1.trade_status = 1 THEN 2
           WHEN t1.trade_status = 14 THEN 3
           WHEN t1.trade_status = 22 THEN 4
           WHEN t1.trade_status = 26 THEN 7
           WHEN t1.trade_status = 28 THEN 12
           WHEN t1.trade_status = 38 THEN 15
           WHEN t1.trade_status = 16 THEN 16
           WHEN t1.trade_status = 20 THEN 17
           WHEN t1.trade_status = 39 THEN 19
           ELSE 0
    END                                                          AS trade_status
     , entrust_date
     , DATE_FORMAT(t1.entrust_time, 'yyyy-MM-dd HH:mm:ss')       AS entrust_time
     , t1.quantity_share                                         AS entrust_quantity
     , t1.entrust_price
     , t1.success_quantity_share                                 AS trade_quantity
     , t1.success_price                                          AS trade_price
     , t1.success_amount
     , DATE_FORMAT(t1.trade_date, 'yyyyMMdd')                    AS trade_date
     , t1.stock_type
     , t1.price_entrust_limit
     , t1.time_in_force
     , t1.expire_day
     , t2.arabic_name
     , t2.arabic_abbr_name
     , DATE_FORMAT(`current_timestamp`(), 'yyyy-MM-dd HH:mm:ss') AS created_time
     , DATE_FORMAT(`current_timestamp`(), 'yyyy-MM-dd HH:mm:ss') AS updated_time
     , DATE_FORMAT(t1.trade_date, 'yyyy-MM-dd HH:mm:ss')         AS transact_time
     , t1.id                                                     AS order_id
     , NVL(GET_JSON_OBJECT(t1.features, '$.displaySize'), 0)     AS display_size
     , NVL(GET_JSON_OBJECT(t1.features, '$.contractSize'), 1)    AS contract_size
     , GET_JSON_OBJECT(t1.features, '$.expireDate')              AS expire_date
     , t1.trade_platform
     , get_json_object(t1.features,'$.rejectCode') as reject_code
     , get_json_object(t1.features,'$.rejetParam') as reject_param
     , trade_date                                                AS ds
FROM (SELECT *, DATE_FORMAT(entrust_time, 'yyyyMMdd') AS entrust_date
      FROM sahm_dwd.dwd_sas_trd_stock_trade_order_df) t1 -- 交易日（沙特时区） 分区
         LEFT JOIN (select * from sahm_dwd.dwd_sas_var_security_basic_info_di where ds='${v_start_date}') t2 ON t1.stock_id = t2.id
WHERE (t1.sys_process_status IN (52, 56) OR expire_day <= 0);

-- 不同地区股票union
DROP TABLE IF EXISTS tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_tmp_002;
CREATE TABLE tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_tmp_002 STORED AS PARQUET AS
SELECT init_date
     , account_owner_id
     , asset_account_id
     , market
     , stock_code
     , stock_name
     , entrust_side
     , trade_status
     , entrust_date
     , entrust_time
     , entrust_quantity
     , entrust_price
     , trade_quantity
     , trade_price
     , success_amount
     , trade_date
     , stock_type
     , price_entrust_limit
     , time_in_force
     , expire_day
     , arabic_name
     , arabic_abbr_name
     , created_time
     , updated_time
     , transact_time
     , order_id
     , display_size
     , contract_size
     , expire_date
     , `current_timestamp`() AS data_load_time
     , trade_platform
     , reject_code
     , reject_param
     , ds
FROM tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_us_tmp0101
UNION ALL
SELECT init_date
     , account_owner_id
     , asset_account_id
     , market
     , stock_code
     , stock_name
     , entrust_side
     , trade_status
     , entrust_date
     , entrust_time
     , entrust_quantity
     , entrust_price
     , trade_quantity
     , trade_price
     , success_amount
     , trade_date
     , stock_type
     , price_entrust_limit
     , time_in_force
     , expire_day
     , arabic_name
     , arabic_abbr_name
     , created_time
     , updated_time
     , transact_time
     , order_id
     , display_size
     , contract_size
     , expire_date
     , `current_timestamp`() AS data_load_time
     , trade_platform
     , reject_code
     , reject_param
     , ds
FROM tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_sa_tmp0102;

-- 写入正式表
INSERT OVERWRITE TABLE sahm_ads.ads_sa_app_history_stock_trade_order_di PARTITION (ds)
SELECT init_date
     , account_owner_id
     , asset_account_id
     , market
     , stock_code
     , stock_name
     , entrust_side
     , trade_status
     , entrust_date
     , entrust_time
     , entrust_quantity
     , entrust_price
     , trade_quantity
     , trade_price
     , success_amount
     , trade_date
     , stock_type
     , price_entrust_limit
     , time_in_force
     , expire_day
     , arabic_name
     , arabic_abbr_name
     , created_time
     , updated_time
     , transact_time
     , order_id
     , display_size
     , contract_size
     , expire_date
     , data_load_time
     , trade_platform
     , reject_code
     , reject_param
     , ds
FROM tmp_sahm_ads.ads_sa_app_history_stock_trade_order_di_prj_tmp_002;