
SET hivevar:v_start_date=${start_date};
SET hivevar:v_end_date=${end_date};
SELECT '${v_start_date}', '${v_end_date}', 'date_oylz'
LIMIT 1;
-- 行情数据-临时表 //visit_time为utc时间，转本地时间时， 沙特市场 +3小时，其他的为美东市场，-5小时
ADD JAR hdfs://ip-172-33-69-37.ap-east-1.compute.internal:8020/user/oylz/hive-udf-oylz.jar;
CREATE TEMPORARY FUNCTION getIpCountry AS 'com.hst.LocationCountry'; --149.86.69.188

DROP TABLE IF EXISTS tmp_sahm_dwd.dwd_sas_trd_market_visit_log_di_prj_tmp001;
CREATE TABLE tmp_sahm_dwd.dwd_sas_trd_market_visit_log_di_prj_tmp001 STORED AS PARQUET AS
SELECT agent
     , appType
     , clientType
     , dataType
     ,'' as depthbooktotalviewpermission --todo
     , depthBookFlag
     , ecs
     , hasBeforeOrAfterUs
     , hqSaudiBusinessUser
     , hqSaudiPermission
     , hqUsOptionPermission
     , hqUsPermission
     , imei
     , ip
     , `if`(ip IS NOT NULL AND ip != '', getIpCountry(ip), '中国') AS country
     , marketType
     , memberId
     , securityCode
     , sid
     , source
     , type
     , VERSION
     , visitTime
     , FROM_UNIXTIME(INT(visitTime / 1000), 'yyyy-MM-dd HH:mm:ss') AS origindaytime
     , FROM_UNIXTIME(INT(visitTime / 1000), 'yyyy-MM-dd')          AS originday
     , (CASE
            WHEN marketType = 'Saudi' THEN FROM_UNIXTIME(INT(visitTime / 1000) + 3 * 3600, 'yyyy-MM-dd HH:mm:ss')
            WHEN marketType = 'US'    THEN
                FROM_UNIXTIME(INT(visitTime / 1000) - 5 * 3600, 'yyyy-MM-dd HH:mm:ss')
            ELSE FROM_UNIXTIME(INT(visitTime / 1000), 'yyyy-MM-dd HH:mm:ss')
        END)                                                       AS realdaytime
     , `current_timestamp`()                                       AS data_load_time
     , ds
FROM sahm_ods.ods_ksa_es_ksa_data_analyzer
WHERE ds >= '${v_start_date}'
  AND ds <= '${v_end_date}';

-- 行情数据-写入正式表
INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_market_visit_log_di PARTITION (ds)
SELECT memberid
     , SUBSTR(realdaytime, 1, 10) AS realday
     , realdaytime
     , originday
     , origindaytime
     , visittime
     , apptype
     , clienttype
     , datatype
     , depthbooktotalviewpermission
     , hqsaudipermission
     , depthbookflag
     , hqsaudibusinessuser
     , hqusoptionpermission
     , hquspermission
     , imei
     , ip
     , country
     , markettype
     , securitycode
     , sid
     , source
     , VERSION
     , data_load_time
     , SUBSTR(realdaytime, 1, 10) as ds
FROM tmp_sahm_dwd.dwd_sas_trd_market_visit_log_di_prj_tmp001
WHERE SUBSTR(realdaytime, 1, 10) >= '${v_start_date}'
  AND SUBSTR(realdaytime, 1, 10) <= '${v_end_date}';
;