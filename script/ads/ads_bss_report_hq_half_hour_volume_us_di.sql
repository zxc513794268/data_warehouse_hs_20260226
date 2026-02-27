-- 程序名称:ads_bss_report_hq_half_hour_volume_us_di.sql
-- 功能描述:计算股票半小时成交量
-- 业务描述:
-- 参数描述:
-- 执行频率：day
-- @Author:louzhu.ouyang
-- @Time:20250411
-- 处理逻辑：
-- 变更日志:
-- 总共依赖2张表
-- dwd(2张):
-- 1:sahm_dwd.dwd_sas_var_us_hq_minutes_30_data_di
-- 2:sahm_dwd.dwd_sas_var_us_hq_ptrade_minutes_30_data_di

-- 行情半小时成交量
DROP TABLE IF EXISTS tmp_sahm_ads.ads_bss_report_hq_half_hour_volume_us_di_tmp;
CREATE TABLE tmp_sahm_ads.ads_bss_report_hq_half_hour_volume_us_di_tmp STORED AS PARQUET AS
SELECT ds                                            AS kline_date
     , kline_time
     , 'P'                                           AS market
     , stock_code
     , SUM(volume)                                   AS volume
     , SUM(IF(trade_session_type = -1, volume, 0))   AS volume_pre
     , SUM(IF(trade_session_type = 0, volume, 0))    AS volume_mid
     , SUM(IF(trade_session_type = -2, volume, 0))   AS volume_post
     , SUM(turnover)                                 AS turnover
     , SUM(IF(trade_session_type = -1, turnover, 0)) AS turnover_pre
     , SUM(IF(trade_session_type = 0, turnover, 0))  AS turnover_mid
     , SUM(IF(trade_session_type = -2, turnover, 0)) AS turnover_post
     , ds
FROM (SELECT kline_date
           , kline_time
           , stock_code
           , 0 AS trade_session_type
           , volume
           , turnover
           , ds
      FROM sahm_dwd.dwd_sas_var_us_hq_minutes_30_data_di -- 美股盘中
      WHERE ds >= '${start_date}'
        AND ds <= '${end_date}'
      UNION ALL
      SELECT kline_date
           , kline_time
           , stock_code
           , trade_session_type
           , volume
           , turnover
           , ds
      FROM sahm_dwd.dwd_sas_var_us_hq_ptrade_minutes_30_data_di --美股盘前盘后
      WHERE ds >= '${start_date}'
        AND ds <= '${end_date}') t1
GROUP BY ds, kline_time, stock_code;

INSERT OVERWRITE TABLE sahm_ads.ads_bss_report_hq_half_hour_volume_us_di PARTITION (ds)
SELECT kline_date    -- 交易日期,yyyy-MM-dd
     , kline_time    -- 交易时分(最多7位数，精确到毫秒),hhmmssSSS，如17:30表示为173000000，8:30表示为83000000
     , stock_code    -- 股票代码
     , market        -- 市场
     , volume        -- 成交量
     , volume_pre    -- 盘前成交量
     , volume_mid    -- 盘前成交量
     , volume_post   -- 盘后成交量
     , turnover      -- 成交量
     , turnover_pre  -- 盘前成交额
     , turnover_mid  -- 盘前成交额
     , turnover_post -- 盘后成交额
     , ds            -- 分区字段
FROM tmp_sahm_ads.ads_bss_report_hq_half_hour_volume_us_di_tmp;