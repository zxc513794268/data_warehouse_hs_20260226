/*
@author:   junpeng.quan
@time:     2024/12/12 11:45
@version:  1.0.0
@desc:     订单合并需求，文档链接: https://e5mgsch64p.feishu.cn/wiki/WygGwkxKxiT2qMkDoNpcLxpenwf
@source:

*/

CREATE OR REPLACE TEMPORARY VIEW merged_trade_order AS
SELECT COALESCE(sto.init_date, co.init_date)           AS init_date
     , COALESCE(sto.account_owner_id, co.user_id)      AS account_owner_id
     , COALESCE(sto.fund_account, co.fund_account)     AS fund_account
     , COALESCE(sto.market, co.market)                 AS market
     , COALESCE(sto.stock_code, co.stock_code)         AS stock_code
     , COALESCE(sto.app_status, co.app_status)         AS app_status
     , COALESCE(sto.last_updated, co.last_update_time) AS last_updated
     , COALESCE(co.unique_idx, sto.unique_idx)         AS unique_idx
     , sto.stock_name
     , sbi.arabic_name
     , sbi.arabic_abbr_name
     , sto.entrust_side
     , sto.trade_status
     , sto.entrust_date
     , sto.entrust_time
     , sto.entrust_quantity
     , sto.entrust_price
     , sto.trade_quantity
     , sto.trade_price
     , sto.success_amount
     , sto.trade_date
     , sto.stock_type
     , sto.price_entrust_limit
     , sto.time_in_force
     , sto.expire_day
     , sto.order_created_time
     , sto.order_updated_time
     , sto.transact_time
     , sto.order_id
     , sto.display_size
     , sto.contract_size
     , sto.expire_date
     , sto.trade_platform
     , sto.reject_code
     , sto.reject_param
     , sto.from_source_type
     , sto.from_source_id
     , sto.from_source_sub_id
     , co.cond_order_id
     , co.market_code
     , co.security_code
     , co.member_id
     , co.user_id
     , co.security_name
     , co.security_name_en
     , co.security_name_trade_en
     , co.security_name_tw
     , co.security_name_ar
     , co.security_name_ar_abbr
     , co.data_type
     , co.cond_type
     , co.cond1_type
     , co.cond1_track_type
     , co.cond1_value
     , co.cond1_price_type
     , co.cond1_price
     , co.cond2_type
     , co.cond2_track_type
     , co.cond2_value
     , co.cond2_price_type
     , co.cond2_price
     , co.cond_and_or
     , co.buy_or_sell
     , co.volume
     , co.high
     , co.low
     , co.cond_order_status
     , co.start_time
     , co.end_time
     , co.create_time
     , co.last_update_time
     , co.entrust_no
     , co.bss_entrust_result
     , co.order_time
     , co.order_price
     , co.order_volume
     , co.error_code
     , co.feature
     , co.operator_no
     , co.op_remark
     , co.cond_from
     , co.profit_loss_id
     , co.goal_security_code
     , co.goal_market_code
     , co.goal_security_name
     , co.goal_security_name_en
     , co.goal_security_name_trade_en
     , co.goal_security_name_tw
     , co.goal_security_name_ar
     , co.goal_security_name_ar_abbr
     , co.goal_data_type
     , co.entrust_flag
     , co.user_ip
     , co.activation_value
     , co.cond_channel
     , co.basic_price_type
     , co.basic_price
     , co.relation_id
     , co.nested_user_order_id
     , co.order_type
     , co.call_or_put
     , co.validity
     , co.create_price
FROM (
         --     美股订单数据
         SELECT DATE_FORMAT(FROM_UTC_TIMESTAMP(TO_UTC_TIMESTAMP(update_time_utc, 'Asia/Riyadh'), 'America/New_York'),
                            'yyy-MM-dd')                                  AS init_date
              , account_owner_id
              , SUBSTR(asset_account_id, 2, 9)                            AS fund_account
              , '2'                                                       AS market
              , stock_code
              , stock_name
              , side                                                      AS entrust_side
              , CASE
                    WHEN sys_process_status IN (56, 16) AND CAST(cumulative_quantity AS DECIMAL) > 0 AND
                         CAST(cumulative_quantity AS DECIMAL) < CAST(quantity AS DECIMAL)                     THEN 12
                    WHEN sys_process_status IN (56, 16) AND (CAST(cumulative_quantity AS DECIMAL) <= 0 OR
                                                             CAST(cumulative_quantity AS DECIMAL) >=
                                                             CAST(quantity AS DECIMAL))                       THEN 7
                    WHEN cancel_entrust_id <> 0 AND trade_status <> 2 AND CAST(flag_bit AS INT) & 1 = 1       THEN 10
                    WHEN cancel_entrust_id <> 0 AND trade_status <> 2 AND CAST(flag_bit AS INT) & 1 <> 1      THEN 5
                    WHEN cancel_entrust_id <> 0 AND trade_status = 2 AND CAST(flag_bit AS INT) & 1 <> 1       THEN 6
                    WHEN cancel_entrust_id <> 0 AND trade_status = 2 AND CAST(flag_bit AS INT) & 1 = 1        THEN 11
                    WHEN entrust_id_on_road <> 0 AND local_order_type = 14 AND CAST(flag_bit AS INT) & 1 = 1  THEN 16
                    WHEN entrust_id_on_road <> 0 AND local_order_type = 14 AND CAST(flag_bit AS INT) & 1 <> 1 THEN 3
                    WHEN entrust_id_on_road <> 0 AND local_order_type <> 14 AND trade_status = 2 AND
                         CAST(flag_bit AS INT) & 1 <> 1                                                       THEN 9
                    WHEN entrust_id_on_road <> 0 AND local_order_type <> 14 AND trade_status = 2 AND
                         CAST(flag_bit AS INT) & 1 = 1                                                        THEN 14
                    WHEN entrust_id_on_road <> 0 AND local_order_type <> 14 AND trade_status <> 2 AND
                         CAST(flag_bit AS INT) & 1 = 1                                                        THEN 13
                    WHEN entrust_id_on_road <> 0 AND local_order_type <> 14 AND trade_status <> 2 AND
                         CAST(flag_bit AS INT) & 1 <> 1                                                       THEN 8
                    WHEN trade_status IN (44, 46, 50) AND CAST(flag_bit AS INT) & 1 <> 1                      THEN 3
                    WHEN trade_status IN (44, 46, 50) AND CAST(flag_bit AS INT) & 1 = 1                       THEN 16
                    WHEN trade_status = 2                                                                     THEN 1
                    WHEN trade_status = 1                                                                     THEN 2
                    WHEN trade_status = 14                                                                    THEN 3
                    WHEN trade_status = 22                                                                    THEN 4
                    WHEN trade_status = 26                                                                    THEN 7
                    WHEN trade_status = 28                                                                    THEN 12
                    WHEN trade_status = 38                                                                    THEN 15
                    WHEN trade_status = 16                                                                    THEN 16
                    WHEN trade_status = 20                                                                    THEN 17
                    WHEN trade_status = 39                                                                    THEN 19
                    ELSE 0
             END                                                          AS trade_status
              , DATE_FORMAT(FROM_UTC_TIMESTAMP(TO_UTC_TIMESTAMP(entrust_time, 'Asia/Riyadh'), 'America/New_York'),
                            'yyyyMMdd')                                   AS entrust_date
              , UNIX_TIMESTAMP(CAST(entrust_time AS TIMESTAMP)) * 1000    AS entrust_time --委托时间
              , quantity                                                  AS entrust_quantity
              , price                                                     AS entrust_price
              , cumulative_quantity                                       AS trade_quantity
              , average_price                                             AS trade_price
              , cumulative_amount                                         AS success_amount
              , DATE_FORMAT(trade_date, 'yyyyMMdd')                       AS trade_date
              , stock_type
              , local_order_type                                          AS price_entrust_limit
              , ''                                                        AS time_in_force
              , ''                                                        AS expire_day
              , DATE_FORMAT(`current_timestamp`(), 'yyyy-MM-dd HH:mm:ss') AS order_created_time
              , DATE_FORMAT(`current_timestamp`(), 'yyyy-MM-dd HH:mm:ss') AS order_updated_time
              , DATE_FORMAT(trade_date, 'yyyy-MM-dd HH:mm:ss')            AS transact_time
              , id                                                        AS order_id
              , NVL(GET_JSON_OBJECT(features, '$.displaySize'), 0)        AS display_size
              , NVL(GET_JSON_OBJECT(features, '$.contractSize'), 1)       AS contract_size
              , ''                                                        AS expire_date
              , trade_platform
              , GET_JSON_OBJECT(features, '$.rejectCode')                 AS reject_code
              , GET_JSON_OBJECT(features, '$.rejectParam')                AS reject_param
              , from_source_type
              , from_source_id
              , from_source_sub_id
              , stock_id
              , CASE
                    WHEN order_status IN (2, 4, 5) AND cumulative_quantity > 0 THEN '6'
                    WHEN order_status = 3                                      THEN '7'
                    WHEN order_status = 4 AND cumulative_quantity <= 0         THEN '4'
                    WHEN order_status = 5 AND cumulative_quantity <= 0         THEN '5'
                    ELSE 0 END                                            AS app_status
              , UNIX_TIMESTAMP(CAST(update_time_utc AS TIMESTAMP)) * 1000 AS last_updated --最后更新时间
              , CONCAT('PO', LPAD(id, 10, '0'))                           AS unique_idx
         FROM sahm_dwd.dwd_sas_trd_us_trade_order_df
         UNION ALL
         --          沙股订单数据
         SELECT SUBSTR(update_time_utc, 1, 10)                            AS init_date
              , account_owner_id
              , SUBSTR(asset_account_id, 2, 9)                            AS fund_account
              , STRING(market)                                            AS market
              , stock_code
              , stock_name
              , buy_or_sell                                               AS entrust_side
              , CASE
                    WHEN sys_process_status IN (56, 16) AND CAST(success_quantity_share AS DECIMAL) > 0 AND
                         CAST(success_quantity_share AS DECIMAL) < CAST(quantity_share AS DECIMAL)       THEN 12
                    WHEN sys_process_status IN (56, 16) AND (CAST(success_quantity_share AS DECIMAL) <= 0 OR
                                                             CAST(success_quantity_share AS DECIMAL) >=
                                                             CAST(quantity_share AS DECIMAL))            THEN 7
                    WHEN cancel_entrust_id <> 0 AND trade_status <> 2 AND CAST(flag_bit AS INT) & 1 = 1
                                                                                                         THEN 10
                    WHEN cancel_entrust_id <> 0 AND trade_status <> 2 AND CAST(flag_bit AS INT) & 1 <> 1 THEN 5
                    WHEN cancel_entrust_id <> 0 AND trade_status = 2 AND CAST(flag_bit AS INT) & 1 <> 1  THEN 6
                    WHEN cancel_entrust_id <> 0 AND trade_status = 2 AND CAST(flag_bit AS INT) & 1 = 1
                                                                                                         THEN 11
                    WHEN entrust_id_on_road <> 0 AND price_entrust_limit = 14 AND CAST(flag_bit AS INT) & 1 = 1
                                                                                                         THEN 16
                    WHEN entrust_id_on_road <> 0 AND price_entrust_limit = 14 AND
                         CAST(flag_bit AS INT) & 1 <> 1                                                  THEN 3
                    WHEN entrust_id_on_road <> 0 AND price_entrust_limit <> 14 AND trade_status = 2 AND
                         CAST(flag_bit AS INT) & 1 <> 1                                                  THEN 9
                    WHEN entrust_id_on_road <> 0 AND price_entrust_limit <> 14 AND trade_status = 2 AND
                         CAST(flag_bit AS INT) & 1 = 1
                                                                                                         THEN 14
                    WHEN entrust_id_on_road <> 0 AND price_entrust_limit <> 14 AND trade_status <> 2 AND
                         CAST(flag_bit AS INT) & 1 = 1
                                                                                                         THEN 13
                    WHEN entrust_id_on_road <> 0 AND price_entrust_limit <> 14 AND trade_status <> 2 AND
                         CAST(flag_bit AS INT) & 1 <> 1                                                  THEN 8
                    WHEN trade_status IN (44, 46, 50) AND CAST(flag_bit AS INT) & 1 <> 1                 THEN 3
                    WHEN trade_status IN (44, 46, 50) AND CAST(flag_bit AS INT) & 1 = 1                  THEN 16
                    WHEN trade_status = 2                                                                THEN 1
                    WHEN trade_status = 1                                                                THEN 2
                    WHEN trade_status = 14                                                               THEN 3
                    WHEN trade_status = 22                                                               THEN 4
                    WHEN trade_status = 26                                                               THEN 7
                    WHEN trade_status = 28                                                               THEN 12
                    WHEN trade_status = 38                                                               THEN 15
                    WHEN trade_status = 16                                                               THEN 16
                    WHEN trade_status = 20                                                               THEN 17
                    WHEN trade_status = 39                                                               THEN 19
                    ELSE 0
             END                                                          AS trade_status
              , DATE_FORMAT(entrust_time, 'yyyyMMdd')                     AS entrust_date
              , UNIX_TIMESTAMP(CAST(entrust_time AS TIMESTAMP)) * 1000    AS entrust_time --委托时间
              , quantity_share                                            AS entrust_quantity
              , entrust_price
              , success_quantity_share                                    AS trade_quantity
              , success_price                                             AS trade_price
              , success_amount
              , DATE_FORMAT(trade_date, 'yyyyMMdd')                       AS trade_date
              , stock_type
              , price_entrust_limit
              , time_in_force
              , expire_day
              , DATE_FORMAT(`current_timestamp`(), 'yyyy-MM-dd HH:mm:ss') AS order_created_time
              , DATE_FORMAT(`current_timestamp`(), 'yyyy-MM-dd HH:mm:ss') AS order_updated_time
              , DATE_FORMAT(trade_date, 'yyyy-MM-dd HH:mm:ss')            AS transact_time
              , id                                                        AS order_id
              , NVL(GET_JSON_OBJECT(features, '$.displaySize'), 0)        AS display_size
              , NVL(GET_JSON_OBJECT(features, '$.contractSize'), 1)       AS contract_size
              , GET_JSON_OBJECT(features, '$.expireDate')                 AS expire_date
              , trade_platform
              , GET_JSON_OBJECT(features, '$.rejectCode')                 AS reject_code
              , GET_JSON_OBJECT(features, '$.rejetParam')                 AS reject_param
              , from_source_type
              , from_source_id
              , from_source_sub_id
              , stock_id
              , CASE
                    WHEN order_status IN (2, 4, 5) AND success_quantity_share > 0 THEN '6'
                    WHEN order_status = 3                                         THEN '7'
                    WHEN order_status = 4 AND success_quantity_share <= 0         THEN '4'
                    WHEN order_status = 5 AND success_quantity_share <= 0         THEN '5'
                    ELSE 0 END                                            AS app_status
              , UNIX_TIMESTAMP(CAST(update_time_utc AS TIMESTAMP)) * 1000 AS last_updated
              , CONCAT('SO', LPAD(id, 10, '0'))                           AS unique_idx
         FROM sahm_dwd.dwd_sas_trd_stock_trade_order_df
         WHERE (sys_process_status IN (52, 56)
             OR expire_day <= 0)
     ) sto
LEFT JOIN (
              --               股票基础信息
              SELECT id
                   , arabic_name
                   , arabic_abbr_name
              FROM sahm_dwd.dwd_sas_var_security_basic_info_di
              WHERE ds = '${ds}'
          ) sbi
ON sto.stock_id = sbi.id
FULL JOIN (
              --               条件单数据
              SELECT CASE
                         WHEN market_code = 'P' THEN DATE_FORMAT(FROM_UTC_TIMESTAMP(
                                                                         FROM_UNIXTIME(last_update_time / 1000, 'yyyy-MM-dd HH:mm:ss'),
                                                                         'America/New_York'), 'yyyy-MM-dd')
                         WHEN market_code = 'S' THEN DATE_FORMAT(FROM_UTC_TIMESTAMP(
                                                                         FROM_UNIXTIME(last_update_time / 1000, 'yyyy-MM-dd HH:mm:ss'),
                                                                         'Asia/Riyadh'), 'yyyy-MM-dd')
                  END                                                  AS init_date
                   , id                                                AS cond_order_id
                   , user_id
                   , fund_account
                   , member_id
                   , market_code
                   , CASE
                         WHEN market_code = 'P' THEN '2'
                         WHEN market_code = 'S' THEN '8'
                         ELSE market_code END                          AS market
                   , stock_code                                        AS security_code
                   , IF(cond_type = 4, goal_security_code, stock_code) AS stock_code
                   , security_name
                   , security_name_en
                   , security_name_trade_en
                   , security_name_tw
                   , security_name_ar
                   , security_name_ar_abbr
                   , data_type
                   , cond_type
                   , cond1_type
                   , cond1_track_type
                   , cond1_value
                   , cond1_price_type
                   , cond1_price
                   , cond2_type
                   , cond2_track_type
                   , cond2_value
                   , cond2_price_type
                   , cond2_price
                   , cond_and_or
                   , buy_or_sell
                   , volume
                   , high
                   , low
                   , status                                            AS cond_order_status
                   , start_time
                   , end_time
                   , create_time
                   , last_update_time
                   , entrust_no
                   , bss_entrust_result
                   , order_time
                   , order_price
                   , order_volume
                   , error_code
                   , feature
                   , operator_no
                   , op_remark
                   , cond_from
                   , profit_loss_id
                   , goal_security_code
                   , goal_market_code
                   , goal_security_name
                   , goal_security_name_en
                   , goal_security_name_trade_en
                   , goal_security_name_tw
                   , goal_security_name_ar
                   , goal_security_name_ar_abbr
                   , goal_data_type
                   , entrust_flag
                   , user_ip
                   , activation_value
                   , cond_channel
                   , basic_price_type
                   , basic_price
                   , relation_id
                   , nested_user_order_id
                   , order_type
                   , call_or_put
                   , validity
                   , NULL                                              AS create_price
                   , CASE
                         WHEN status IN (6, 8, 9) THEN '7'
                         WHEN status = 4          THEN '5'
                         WHEN status = 10         THEN '4'
                         ELSE 0 END                                    AS app_status
                   , CONCAT('CO', LPAD(id, 10, '0'))                   AS unique_idx
              FROM sahm_dwd.dwd_sas_trd_cond_order_df
          ) co
ON sto.from_source_id = co.cond_order_id AND
   ((sto.from_source_type BETWEEN 1900000 AND 1900010) OR (sto.from_source_type = 1900016));

INSERT OVERWRITE TABLE sahm_ads.ads_sa_app_trade_order_merge_df
SELECT init_date
     , account_owner_id
     , fund_account
     , market
     , stock_code
     , app_status
     , last_updated
     , unique_idx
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
     , order_created_time
     , order_updated_time
     , transact_time
     , order_id
     , display_size
     , contract_size
     , expire_date
     , trade_platform
     , reject_code
     , reject_param
     , from_source_id
     , from_source_type
     , from_source_sub_id
     , cond_order_id
     , user_id
     , member_id
     , market_code
     , security_code
     , security_name
     , security_name_en
     , security_name_trade_en
     , security_name_tw
     , security_name_ar
     , security_name_ar_abbr
     , data_type
     , cond_type
     , cond1_type
     , cond1_track_type
     , cond1_value
     , cond1_price_type
     , cond1_price
     , cond2_type
     , cond2_track_type
     , cond2_value
     , cond2_price_type
     , cond2_price
     , cond_and_or
     , buy_or_sell
     , volume
     , high
     , low
     , cond_order_status
     , start_time
     , end_time
     , create_time
     , last_update_time
     , entrust_no
     , bss_entrust_result
     , order_time
     , order_price
     , order_volume
     , error_code
     , feature
     , operator_no
     , op_remark
     , cond_from
     , profit_loss_id
     , goal_security_code
     , goal_market_code
     , goal_security_name
     , goal_security_name_en
     , goal_security_name_trade_en
     , goal_security_name_tw
     , goal_security_name_ar
     , goal_security_name_ar_abbr
     , goal_data_type
     , entrust_flag
     , user_ip
     , activation_value
     , cond_channel
     , basic_price_type
     , basic_price
     , relation_id
     , nested_user_order_id
     , order_type
     , call_or_put
     , validity
     , create_price
     , CURRENT_TIMESTAMP() AS data_load_time
FROM merged_trade_order
WHERE !(((from_source_type BETWEEN 1900000 AND 1900010) OR (from_source_type = 1900016)) AND
       from_source_id IS NOT NULL AND cond_order_id IS NULL);