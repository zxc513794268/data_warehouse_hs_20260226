#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_auto_trade_task_relation_di.py
# 程序版本 : V1.00
# Date    : 2024-10-12 11:53:27.077455
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_bss_auto_trade_task_relation_df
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
    target_table = "sahm_dwd.dwd_sas_agt_auto_trade_task_relation_di"
    source_table = "sahm_ods.ods_ksa_bss_auto_trade_task_relation_df"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_agt_auto_trade_task_relation_di 
	SELECT
	    id,
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            task_id,
            contract_no,
            order_id,
            side,
            auto,
            account_owner_id,
            asset_account_id,
            is_deleted,
            features,
            create_by,
            update_by,
            create_time,
            update_time
        ,CURRENT_TIMESTAMP as load_time
        ,'bss_misc' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'auto_trade_task_relation' AS source_eng_tab_name
	    ,'{execution_date}' 
	FROM  sahm_ods.ods_ksa_bss_auto_trade_task_relation_df 
	      
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()