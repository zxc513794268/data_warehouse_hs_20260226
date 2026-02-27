#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_var_hq_minutes_30_data_di.py
# 程序版本 : V1.00
# Date    : 2025-04-22 06:11:29.041448
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_hq_history_hq_minutes_30_data_0_di
# 变更日志 :
# **************************************************************************************************
from pyspark import StorageLevel
from pyspark.sql import SparkSession
import sys
import datetime


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_var_hq_minutes_30_data_di"
    source_table = "sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_0_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # 分区表初始化时，删除所有分区,spark SQL 只能一个一个分区删除
    if sync_type == 'init' and target_table.endswith('_di'):
        tb_partitions = spark.sql(f'show partitions {target_table}').collect()
        for tb_partition in tb_partitions:
            print(f'删除分区：{tb_partition.partition}')
            pt_date = tb_partition.partition.replace('ds=', '')
            spark.sql(f"alter table {target_table} drop if exists partition(ds='{pt_date}')")
    sql = f"""
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_var_hq_minutes_30_data_di 

SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_0' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_0_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_1' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_1_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_2' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_2_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_3' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_3_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_4' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_4_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_5' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_5_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_6' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_6_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_7' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_7_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_8' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_8_di 
	      
	WHERE ds='{ods_partition}'
   UNION ALL 
SELECT
	    id,
            security_code as stock_code,
            data_type,
            kline_date,
            kline_time,
            open,
            high,
            low,
            close,
            pre_close,
            volume,
            ext_volume,
            turnover,
            kline_datetime,
            created_date,
            updated_date,
            vwap
        ,CURRENT_TIMESTAMP as load_time
        ,'hq_history' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_30_data_9' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_hq_history_hq_minutes_30_data_9_di 
	      
	WHERE ds='{ods_partition}'
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()