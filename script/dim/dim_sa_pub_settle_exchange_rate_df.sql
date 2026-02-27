-- # *************************************************************************************************
-- # ** Program Name          : dim_sa_pub_settle_exchange_rate_df
-- # ** Program Version       : V1.0.0
-- # ** Business Description  : 汇率表
-- # ** Parameter Description :
-- # exchange_rate_type:
--     # 1   交易所汇率
--     # 2  帐面汇率  --历史汇率
--     # 3  即期汇率
--     # 4 结算汇率
-- origin_money_type/dest_money_type:
--     # 1:CNY;2:HKD;4:USD;32:SAR
-- # ** Execution Frequency   : day
-- # ** Author                : louzhu
-- # ** Create Date           : 2023-10-17
-- # ** Data Source           : ods_ksa_settle_exchange_rate_df
-- # ** Log                   :
-- # **************************************************************************************************

SET hivevar:v_curr_date = ${start_date};
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_tmp_currency_dict;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_tmp_currency_dict AS
SELECT entry_value AS money_type_code, entry_key AS currency
FROM sahm_dwd.dwd_sa_pub_sys_dict_entry_df
WHERE entry_catalog_code = 11002
  AND active = 1
UNION
SELECT 1 AS money_type_code, 'CNY' AS currency
UNION
SELECT 2 AS money_type_code, 'HKD' AS currency
;
-- ods当天原始数据，同业务库一致
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001 STORED AS PARQUET AS
SELECT base.id
     , src.currency AS origin_currency
     , dst.currency AS dest_currency
     , base.balance_log_date
     , base.from_source_id
     , base.exchange_rate_type
     , base.origin_money_type
     , base.dest_money_type
     , base.rate
     , base.calculate_method
     , base.begin_date
     , base.end_date
     , base.data_status
FROM (SELECT id
           , FROM_UNIXTIME(UNIX_TIMESTAMP(balance_log_date, 'yyyyMMdd'), 'yyyy-MM-dd') AS balance_log_date
           , from_source_id
           , exchange_rate_type
           , origin_money_type
           , dest_money_type
           , DOUBLE(rate)                                                              AS rate
           , INT(calculate_method)                                                     AS calculate_method
           , begin_date
           , end_date
           , data_status
      FROM sahm_ods.ods_ksa_settle_exchange_rate_df
      WHERE ds = '${v_curr_date}'
        AND balance_log_date = REPLACE('${v_curr_date}', '-', '')
        AND data_status <> '-99') base
         LEFT JOIN tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_tmp_currency_dict src
                   ON base.origin_money_type = src.money_type_code
         LEFT JOIN tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_tmp_currency_dict dst
                   ON base.dest_money_type = dst.money_type_code
;

-- 只有除法，没有乘法的汇率，生成乘法
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_mul_tmp002;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_mul_tmp002 STORED AS PARQUET AS
SELECT t1.id
     , t1.origin_currency
     , t1.dest_currency
     , t1.balance_log_date
     , t1.from_source_id
     , t1.exchange_rate_type
     , t1.origin_money_type
     , t1.dest_money_type
     , ROUND(1 / t1.rate, 9) AS rate             --转成乘法汇率
     , 0                     AS calculate_method -- 乘法
     , t1.begin_date
     , t1.end_date
     , t1.data_status
FROM (SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001
      WHERE calculate_method = '1' -- 除法
     ) t1
         JOIN
     (SELECT dv.exchange_rate_type
           , dv.origin_money_type
           , dv.dest_money_type
      FROM (SELECT exchange_rate_type
                 , origin_money_type
                 , dest_money_type
            FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001
            WHERE calculate_method = '1' --除法
           ) dv --除法 division
               LEFT JOIN
           (SELECT calculate_method
                 , exchange_rate_type
                 , origin_money_type
                 , dest_money_type
            FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001
            WHERE calculate_method = '0' --乘法
           ) mt --multiply
           ON dv.exchange_rate_type = mt.exchange_rate_type
               AND dv.origin_money_type = mt.origin_money_type
               AND dv.dest_money_type = mt.dest_money_type
      WHERE mt.calculate_method IS NULL) t2
     ON t1.exchange_rate_type = t2.exchange_rate_type
         AND t1.origin_money_type = t2.origin_money_type
         AND t1.dest_money_type = t2.dest_money_type;

-- 只有乘法，没有除法的汇率，生成除法
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_div_tmp002;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_div_tmp002 STORED AS PARQUET AS
SELECT t1.id
     , t1.origin_currency
     , t1.dest_currency
     , t1.balance_log_date
     , t1.from_source_id
     , t1.exchange_rate_type
     , t1.origin_money_type
     , t1.dest_money_type
     , ROUND(1 / t1.rate, 9) AS rate             --转成除法汇率
     , 1                     AS calculate_method -- 除法
     , t1.begin_date
     , t1.end_date
     , t1.data_status
FROM (SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001
      WHERE calculate_method = '0' -- 乘法
     ) t1
         JOIN
     (SELECT mt.exchange_rate_type
           , mt.origin_money_type
           , mt.dest_money_type
      FROM (SELECT calculate_method
                 , exchange_rate_type
                 , origin_money_type
                 , dest_money_type
            FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001
            WHERE calculate_method = '0' --乘法
           ) mt --multiply
               LEFT JOIN
           (SELECT calculate_method
                 , exchange_rate_type
                 , origin_money_type
                 , dest_money_type
            FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001
            WHERE calculate_method = '1' --除法
           ) dv --除法 division
           ON dv.exchange_rate_type = mt.exchange_rate_type
               AND dv.origin_money_type = mt.origin_money_type
               AND dv.dest_money_type = mt.dest_money_type
      WHERE dv.calculate_method IS NULL) t2
     ON t1.exchange_rate_type = t2.exchange_rate_type
         AND t1.origin_money_type = t2.origin_money_type
         AND t1.dest_money_type = t2.dest_money_type;

-- 生成的乘法、除法及业务库原始数据合并即通过业务库数据填充，并关联dim前一天数据，优先取当天的
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_tmp003;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_tmp003 STORED AS PARQUET AS
SELECT IF(curr.id IS NOT NULL, curr.id, hst.id)                                 AS id
     , IF(curr.id IS NOT NULL, curr.origin_currency, hst.origin_currency)       AS origin_currency
     , IF(curr.id IS NOT NULL, curr.dest_currency, hst.dest_currency)           AS dest_currency
     , IF(curr.id IS NOT NULL, curr.balance_log_date, '${v_curr_date}')         AS balance_log_date
     , IF(curr.id IS NOT NULL, curr.from_source_id, hst.from_source_id)         AS from_source_id
     , IF(curr.id IS NOT NULL, curr.exchange_rate_type, hst.exchange_rate_type) AS exchange_rate_type
     , IF(curr.id IS NOT NULL, curr.origin_money_type, hst.origin_money_type)   AS origin_money_type
     , IF(curr.id IS NOT NULL, curr.dest_money_type, hst.dest_money_type)       AS dest_money_type
     , IF(curr.id IS NOT NULL, curr.rate, hst.rate)                             AS rate
     , IF(curr.id IS NOT NULL, curr.calculate_method, hst.calculate_method)     AS calculate_method
     , IF(curr.id IS NOT NULL, curr.begin_date, hst.begin_date)                 AS begin_date
     , IF(curr.id IS NOT NULL, curr.end_date, hst.end_date)                     AS end_date
     , IF(curr.id IS NOT NULL, curr.data_status, hst.data_status)               AS data_status
     , IF(curr.id IS NOT NULL, 0, 1)                                            AS is_hist_data
     , IF(curr.id IS NOT NULL, 'biz_conf', 'pre_dim')                           AS data_source
     , `current_timestamp`()                                                    AS create_time
     , `current_timestamp`()                                                    AS update_time
FROM (SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_ods_tmp001
      UNION ALL
      SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_mul_tmp002
      UNION ALL
      SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_div_tmp002) curr -- 根据当天业务库数据生成的数据
         FULL JOIN (SELECT *
                    FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
                    WHERE balance_log_date = DATE_SUB('${v_curr_date}', 1) --dim表前一天汇率
) hst
                   ON curr.exchange_rate_type = hst.exchange_rate_type
                       AND curr.origin_money_type = hst.origin_money_type
                       AND curr.dest_money_type = hst.dest_money_type
                       AND curr.calculate_method = hst.calculate_method;


-- 生成最终数据
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_tmp004;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_tmp004 STORED AS PARQUET AS
SELECT id
     , origin_currency
     , dest_currency
     , balance_log_date
     , from_source_id
     , exchange_rate_type
     , origin_money_type
     , dest_money_type
     , rate
     , calculate_method
     , begin_date
     , end_date
     , data_status
     , data_source
     , create_time
     , update_time
FROM sahm_dim.dim_sa_pub_settle_exchange_rate_df
WHERE balance_log_date < '${v_curr_date}'
UNION ALL
SELECT BIGINT(id)
     , origin_currency
     , dest_currency
     , balance_log_date
     , INT(from_source_id)
     , INT(exchange_rate_type)
     , INT(origin_money_type)
     , INT(dest_money_type)
     , rate
     , INT(calculate_method)
     , begin_date
     , end_date
     , data_status
     , data_source
     , STRING(create_time)
     , STRING(update_time)
FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_prj_fill_tmp003;

-- 写入正式表
INSERT OVERWRITE TABLE sahm_dim.dim_sa_pub_settle_exchange_rate_df
SELECT id
     , origin_currency
     , dest_currency
     , balance_log_date
     , from_source_id
     , exchange_rate_type
     , origin_money_type
     , dest_money_type
     , rate
     , calculate_method
     , begin_date
     , end_date
     , data_status
     , data_source
     , create_time
     , update_time
FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_df_tmp004;