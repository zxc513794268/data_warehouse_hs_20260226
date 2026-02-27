#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_pty_mall_product_df.py
# 程序版本 : V1.00
# Date    : 2025-05-27 13:03:43.021525
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_mall_product_df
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
    target_table = "sahm_dwd.dwd_sa_pty_mall_product_df"
    source_table = "sahm_ods.ods_hs_mall_product_df"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_pty_mall_product_df 
	SELECT
	    id,
            mall_type,
            spu_id,
            product_type,
            store_type,
            store_product_id,
            image,
            stock_quantity,
            sell_status,
            price_original,
            price_selling,
            price_currency,
            recommend,
            deleted,
            display_no,
            features,
            features_version,
            created_by,
            updated_by,
            created_time,
            updated_time,
            store_group_id
        ,CURRENT_TIMESTAMP as load_time
        ,'hs_mall' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'mall_product' AS source_eng_tab_name
	     
	FROM  sahm_ods.ods_hs_mall_product_df 
	      
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()