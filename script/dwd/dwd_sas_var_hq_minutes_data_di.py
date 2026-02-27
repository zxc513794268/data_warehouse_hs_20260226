#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_var_hq_minutes_data_di.py
# 程序版本 : V1.00
# Date    : 2023-09-12 19:04:29.131946
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_hq_minutes_data_di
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
    target_table = "sahm_dwd.dwd_sas_var_hq_minutes_data_di"
    source_table = "sahm_ods.ods_ksa_hq_minutes_data_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_var_hq_minutes_data_di 
	 	SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_0' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_0_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_1' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_1_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_2' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_2_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_3' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_3_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_4' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_4_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_5' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_5_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_6' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_6_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_7' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_7_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_8' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_8_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_9' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_9_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_10' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_10_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_11' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_11_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_12' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_12_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_13' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_13_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_14' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_14_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_15' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_15_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_16' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_16_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_17' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_17_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_18' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_18_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_19' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_19_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_20' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_20_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_21' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_21_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_22' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_22_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_23' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_23_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_24' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_24_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_25' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_25_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_26' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_26_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_27' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_27_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_28' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_28_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_29' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_29_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_30' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_30_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_31' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_31_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_32' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_32_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_33' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_33_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_34' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_34_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_35' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_35_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_36' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_36_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_37' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_37_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_38' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_38_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_39' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_39_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_40' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_40_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_41' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_41_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_42' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_42_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_43' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_43_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_44' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_44_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_45' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_45_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_46' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_46_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_47' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_47_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_48' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_48_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_49' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_49_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_50' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_50_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_51' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_51_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_52' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_52_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_53' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_53_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_54' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_54_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_55' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_55_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_56' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_56_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_57' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_57_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_58' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_58_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_59' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_59_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_60' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_60_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_61' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_61_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_62' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_62_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_63' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_63_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_64' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_64_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_65' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_65_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_66' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_66_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_67' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_67_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_68' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_68_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_69' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_69_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_70' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_70_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_71' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_71_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_72' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_72_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_73' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_73_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_74' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_74_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_75' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_75_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_76' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_76_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_77' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_77_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_78' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_78_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_79' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_79_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_80' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_80_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_81' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_81_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_82' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_82_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_83' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_83_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_84' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_84_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_85' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_85_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_86' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_86_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_87' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_87_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_88' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_88_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_89' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_89_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_90' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_90_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_91' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_91_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_92' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_92_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_93' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_93_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_94' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_94_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_95' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_95_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_96' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_96_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_97' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_97_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_98' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_98_di 
	WHERE ds='{ods_partition}' 
union all
		SELECT
	        id,
            security_code,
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
        ,'{ods_partition}' AS source_inst
        ,'hq_minutes_data_99' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(kline_date,'yyyyMMdd'),'yyyy-MM-dd') as ds
	FROM  sahm_ods.ods_ksa_hq_minutes_data_99_di 
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()
