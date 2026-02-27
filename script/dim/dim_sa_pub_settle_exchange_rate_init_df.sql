-- # *************************************************************************************************
-- # ** Program Name          : dim_sa_pub_settle_exchange_rate_init_df
-- # ** Program Version       : V1.0.0
-- # ** Business Description  : 汇率表初始化
-- # ** Parameter Description :
-- # exchange_rate_type:
--     # 1   交易所汇率
--     # 2  帐面汇率  --历史汇率
--     # 3  即期汇率
--     # 4 结算汇率
-- origin_money_type/dest_money_type:
--     # 1:CNY;2:HKD;4:USD;32:SAR
-- # ** Execution Frequency   : 初始化时手动执行
-- # ** Author                : louzhu
-- # ** Create Date           : 2023-10-22
-- # ** Data Source           : ods_ksa_settle_exchange_rate_df
-- #  shell脚本执行命令：sh /home/airflow/airflow/sources/spark/table/dim/dim_sa_pub_settle_exchange_rate_df.sh 开始日期 环境  结束日期
--      如：sh /home/airflow/airflow/sources/spark/table/dim/dim_sa_pub_settle_exchange_rate_df.sh 2023-10-09 uat  2023-10-21
-- # ** Log                   :
-- # **************************************************************************************************

SET hivevar:v_start_date = ${start_date};
SET hivevar:v_end_date = ${end_date};
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_tmp_currency_dict;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_tmp_currency_dict AS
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
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001 STORED AS PARQUET AS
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
      WHERE ds = '${v_end_date}'
        AND balance_log_date <= REPLACE('${v_end_date}', '-', '')
        AND data_status <> '-99') base
         LEFT JOIN tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_tmp_currency_dict src
                   ON base.origin_money_type = src.money_type_code
         LEFT JOIN tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_tmp_currency_dict dst
                   ON base.dest_money_type = dst.money_type_code
;
;

-- 只有除法，没有乘法的汇率，生成乘法
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_mul_tmp002;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_mul_tmp002 STORED AS PARQUET AS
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
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001
      WHERE calculate_method = '1' -- 除法
     ) t1
         JOIN
     (SELECT dv.balance_log_date
           , dv.exchange_rate_type
           , dv.origin_money_type
           , dv.dest_money_type
      FROM (SELECT balance_log_date
                 , exchange_rate_type
                 , origin_money_type
                 , dest_money_type
            FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001
            WHERE calculate_method = '1' --除法
           ) dv --除法 division
               LEFT JOIN
           (SELECT balance_log_date
                 , calculate_method
                 , exchange_rate_type
                 , origin_money_type
                 , dest_money_type
            FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001
            WHERE calculate_method = '0' --乘法
           ) mt --multiply
           ON
               dv.balance_log_date = mt.balance_log_date
                   AND dv.exchange_rate_type = mt.exchange_rate_type
                   AND dv.origin_money_type = mt.origin_money_type
                   AND dv.dest_money_type = mt.dest_money_type
      WHERE mt.calculate_method IS NULL) t2 --只有除法，没有乘法的汇率
     ON
         t1.balance_log_date = t2.balance_log_date
             AND t1.exchange_rate_type = t2.exchange_rate_type
             AND t1.origin_money_type = t2.origin_money_type
             AND t1.dest_money_type = t2.dest_money_type;

-- 只有乘法，没有除法的汇率，生成除法
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_div_tmp002;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_div_tmp002 STORED AS PARQUET AS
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
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001
      WHERE calculate_method = '0' -- 乘法
     ) t1
         JOIN
     (SELECT mt.balance_log_date
           , mt.exchange_rate_type
           , mt.origin_money_type
           , mt.dest_money_type
      FROM (SELECT balance_log_date
                 , calculate_method
                 , exchange_rate_type
                 , origin_money_type
                 , dest_money_type
            FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001
            WHERE calculate_method = '0' --乘法
           ) mt --multiply
               LEFT JOIN
           (SELECT balance_log_date
                 , calculate_method
                 , exchange_rate_type
                 , origin_money_type
                 , dest_money_type
            FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001
            WHERE calculate_method = '1' --除法
           ) dv --除法 division
           ON
               dv.balance_log_date = mt.balance_log_date
                   AND dv.exchange_rate_type = mt.exchange_rate_type
                   AND dv.origin_money_type = mt.origin_money_type
                   AND dv.dest_money_type = mt.dest_money_type
      WHERE dv.calculate_method IS NULL) t2 --只有乘法，没有除法的汇率
     ON
         t1.balance_log_date = t2.balance_log_date
             AND t1.exchange_rate_type = t2.exchange_rate_type
             AND t1.origin_money_type = t2.origin_money_type
             AND t1.dest_money_type = t2.dest_money_type;

-- 生成的每天乘法、除法及业务库原始数据合并
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_biz_curr_tmp003;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_biz_curr_tmp003 STORED AS PARQUET AS
SELECT curr.id
     , curr.origin_currency
     , curr.dest_currency
     , curr.balance_log_date
     , curr.from_source_id
     , curr.exchange_rate_type
     , curr.origin_money_type
     , curr.dest_money_type
     , curr.rate
     , curr.calculate_method
     , curr.begin_date
     , curr.end_date
     , curr.data_status
     , 'biz_conf_init' AS data_source
FROM (SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_ods_tmp001
      UNION ALL
      SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_mul_tmp002
      UNION ALL
      SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_div_tmp002) curr;

-- 生成日历表 用于填充上一个营业日的汇率
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_calendar_tmp001;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_calendar_tmp001 STORED AS PARQUET AS
SELECT fdt.dt                                                                              AS balance_log_date
     , LAST_VALUE(blc.balance_log_date, TRUE)
                  OVER (ORDER BY fdt.dt ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING ) AS last_balance_log_date
FROM (SELECT DATE_ADD('${v_start_date}', i) AS dt
      FROM (SELECT 1) t
               LATERAL VIEW
               POSEXPLODE(SPLIT(REPEAT(',', DATEDIFF('${v_end_date}', '${v_start_date}')), ',')) pe AS i, x) fdt -- full date
         LEFT JOIN(SELECT balance_log_date
                   FROM (SELECT trade_date AS balance_log_date
                         FROM sahm_dim.dim_sa_pub_trade_date_df
                         WHERE (us_trade_status <> '0'
                             OR sa_trade_status <> '0')) t1
                   WHERE balance_log_date >= '${v_start_date}'
                     AND balance_log_date <= '${v_end_date}') blc
                  ON fdt.dt = blc.balance_log_date;


-- 使用上一个营业日的汇率填充
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_biz_pre_tmp004;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_biz_pre_tmp004 STORED AS PARQUET AS
SELECT pre.id
     , pre.origin_currency
     , pre.dest_currency
     , t1.balance_log_date
     , pre.from_source_id
     , pre.exchange_rate_type
     , pre.origin_money_type
     , pre.dest_money_type
     , pre.rate
     , pre.calculate_method
     , pre.begin_date
     , pre.end_date
     , pre.data_status
     , 'pre_fill_init' AS data_source
FROM (SELECT dt.balance_log_date
           , last_balance_log_date
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_calendar_tmp001 dt
               LEFT JOIN (SELECT DISTINCT balance_log_date
                          FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_biz_curr_tmp003) curr
                         ON dt.balance_log_date = curr.balance_log_date
      WHERE curr.balance_log_date IS NULL) t1 --当天没有汇率
         LEFT JOIN tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_biz_curr_tmp003 pre --关联出上一个营业日的汇率
                   ON t1.last_balance_log_date = pre.balance_log_date;

-- 生成每天的汇率默认值
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_rate_default_tmp007;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_rate_default_tmp007 STORED AS PARQUET AS
SELECT df.id
     , df.origin_currency
     , df.dest_currency
     , dt.trade_date  AS balance_log_date
     , df.from_source_id
     , df.exchange_rate_type
     , df.origin_money_type
     , df.dest_money_type
     , df.rate
     , df.calculate_method
     , df.begin_date
     , df.end_date
     , df.data_status
     , df.create_time
     , df.update_time
     , 'default_init' AS data_source
FROM (SELECT trade_date
      FROM sahm_dim.dim_sa_pub_trade_date_df dt
      WHERE trade_date >= '${v_start_date}'
        AND trade_date <= '${v_end_date}') dt
         CROSS JOIN sahm_dim.dim_sa_pub_settle_exchange_rate_default_df df;


-- 使用默认值填充，只是保证下游代码不报错，下游不能使用该数据
-- 生成最终数据
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_tmp006;
CREATE TABLE tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_tmp006 STORED AS PARQUET AS
SELECT BIGINT(IF(rl.id IS NOT NULL, rl.id, df.id))                              AS id
     , IF(rl.id IS NOT NULL, rl.origin_currency, df.origin_currency)            AS origin_currency
     , IF(rl.id IS NOT NULL, rl.dest_currency, df.dest_currency)                AS dest_currency
     , IF(rl.id IS NOT NULL, rl.balance_log_date, df.balance_log_date)          AS balance_log_date
     , INT(IF(rl.id IS NOT NULL, rl.from_source_id, df.from_source_id))         AS from_source_id
     , INT(IF(rl.id IS NOT NULL, rl.exchange_rate_type, df.exchange_rate_type)) AS exchange_rate_type
     , INT(IF(rl.id IS NOT NULL, rl.origin_money_type, df.origin_money_type))   AS origin_money_type
     , INT(IF(rl.id IS NOT NULL, rl.dest_money_type, df.dest_money_type))       AS dest_money_type
     , IF(rl.id IS NOT NULL, rl.rate, df.rate)                                  AS rate
     , INT(`if`(rl.id IS NOT NULL, rl.calculate_method, df.calculate_method))   AS calculate_method
     , IF(rl.id IS NOT NULL, rl.begin_date, df.begin_date)                      AS begin_date
     , IF(rl.id IS NOT NULL, rl.end_date, df.end_date)                          AS end_date
     , INT(IF(rl.id IS NOT NULL, rl.data_status, df.data_status))               AS data_status
     , IF(rl.id IS NOT NULL, rl.data_source, df.data_source)                    AS data_source
     , STRING(`current_timestamp`())                                            AS create_time
     , STRING(`current_timestamp`())                                            AS update_time
FROM (SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_biz_curr_tmp003 -- 营业日汇率
      UNION ALL
      SELECT *
      FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_prj_fill_biz_pre_tmp004 -- 上一个营业日的汇率  id可能为空，上一个营业日没配
      WHERE id IS NOT NULL) rl --真实数据
         FULL JOIN tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_rate_default_tmp007 df --默认值
                   ON rl.balance_log_date = df.balance_log_date
                       AND rl.exchange_rate_type = df.exchange_rate_type
                       AND rl.origin_money_type = df.origin_money_type
                       AND rl.dest_money_type = df.dest_money_type
                       AND rl.calculate_method = df.calculate_method;


-- -- 写入正式表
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
FROM tmp_sahm_dim.dim_sa_pub_settle_exchange_rate_init_df_tmp006;