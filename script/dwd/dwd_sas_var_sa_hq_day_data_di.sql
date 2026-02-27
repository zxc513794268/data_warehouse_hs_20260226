-- *************************************************************************************************
--  程序名称 : dwd_sas_var_sa_hq_day_data_di.sql
--  程序版本 : V1.00
--  Date    : 2023-06-16 17:55:50.661718
--  功能描述 : DWD层入库脚本
--  责任人   : @Aluka
--  执行命令 : @system
--  参数描述 :
--  依赖表   : ods_ksa_hq_history_hq_day_data_di
--  变更日志 :
-- **************************************************************************************************
set hive.exec.dynamic.partition.mode=nonstrict;
set hive.exec.dynamic.partition=true;
set hive.exec.max.dynamic.partitions=10000;

INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_var_sa_hq_day_data_di
SELECT
    id,
            security_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date
    ,CURRENT_TIMESTAMP as load_time
    ,'hq_history' AS source_sys_ident
    ,'hq_history' AS source_inst
    ,'hq_day_data' AS source_eng_tab_name
    ,from_unixtime(to_unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd')
FROM  sahm_ods.ods_ksa_hq_history_hq_day_data_di
WHERE ds='${execution_date}' ;
