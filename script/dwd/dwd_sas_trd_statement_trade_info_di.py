#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_statement_trade_info_di.py
# 程序版本 : V1.00
# Date    : 2025-01-03 09:28:54.871127
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_ows_statement_trade_info_di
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
    target_table = "sahm_dwd.dwd_sas_trd_statement_trade_info_di"
    source_table = "sahm_ods.ods_ksa_ows_statement_trade_info_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_statement_trade_info_di 
	SELECT
	    id,
            funds_account,
            account_number,
            trade_date,
            settlement_date,
            statement_date,
            date_type,
            reference,
            buy_sell,
            purchase_redeem_way,
            item_code,
            item_english,
            item_chinese,
            item_chinese_tradition,
            exchange,
            item_type,
            series,
            ccy,
            units,
            price,
            total_amount,
            trade_amount,
            fare0,
            fare1,
            fare2,
            fare3,
            fare4,
            fare5,
            fare6,
            fare7,
            fare8,
            fare9,
            fare10,
            fare11,
            fare12,
            apply_date_time,
            table_id,
            table_name,
            order_type,
            status,
            created_time,
            updated_time,
            created_by,
            updated_by
        ,CURRENT_TIMESTAMP as load_time
        ,'hs_fund_ows' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'statement_trade_info' AS source_eng_tab_name
	    ,statement_date as ds 
	FROM  sahm_ods.ods_ksa_ows_statement_trade_info_di 
	      
	WHERE ds='{ods_partition}'  and status=1
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()