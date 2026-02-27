#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_var_us_security_definition_df.py
# 程序版本 : V1.00
# Date    : 2023-11-05 13:08:08.223927
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_us_hq_security_definition_df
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
    target_table = "sahm_dwd.dwd_sas_var_us_security_definition_df"
    source_table = "sahm_ods.ods_ksa_us_hq_security_definition_df"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_var_us_security_definition_df 
	SELECT
	    id,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            security_code,
            market_type,
            type,
            is_china_biotics,
            cn_name,
            en_name,
            cn_spell,
            cn_spell_abbr,
            business,
            create_time,
            update_time,
            common_name1,
            common_name2,
            valid_status,
            security_status,
            cn_name_td,
            expire_date,
            last_transaction_date,
            listing_date,
            strike_price,
            cp_flag,
            search_text_en,
            arab_name,
            search_text_arab,
            shariah_flag
        ,CURRENT_TIMESTAMP as load_time
        ,'hs_us_hq' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'us_security_definition' AS source_eng_tab_name
	     
	FROM  sahm_ods.ods_ksa_us_hq_security_definition_df 
	      
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()