#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_us_execution_report_di.py
# 程序版本 : V1.00
# Date    : 2023-12-28 08:43:43.292381
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_oms_us_execution_report_di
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
    target_table = "sahm_dwd.dwd_sas_trd_us_execution_report_di"
    source_table = "sahm_ods.ods_ksa_oms_us_execution_report_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_us_execution_report_di 
	SELECT
	    ID,
            ORDER_ID_FROM_PARTY,
            ORDER_ID_TO_PARTY,
            EXEC_ID,
            EXEC_TRANS_TYPE,
            EXEC_REF_ID,
            ORDER_STATUS,
            ORDER_REJECT_REASON,
            EXEC_TYPE,
            LEAVES_QUANTITY,
            SETTLEMENT_TYPE,
            SYMBOL as STOCK_CODE,
            SIDE,
            ORDER_QUANTITY,
            ORDER_TYPE,
            PRICE,
            STOP_PRICE,
            TIME_IN_FORCE,
            ORDER_CAPACITY,
            LAST_SHARES,
            LAST_PRICE,
            CUMULATIVE_QUANTITY,
            AVERAGE_PRICE,
            TRANSACT_TIME,
            TEXT,
            CLEARING_FIRM,
            CLEARING_ACCOUNT,
            SECURITY_TYPE as STOCK_TYPE,
            PUT_OR_CALL,
            STRIKE_PRICE,
            MATURITY_MONTH_YEAR,
            MATURITY_DAY,
            SECURITY_EXCHANGE,
            EX_DESTINATION,
            LAST_MARKET,
            CUSTOMER_OR_FIRM,
            COMBO_LEG_INFO,
            PIP_EXCHANGES,
            ACCOUNT,
            ORIGIN_ORDER_ID_TO_PARTY,
            TRADING_CLASS,
            STATUS,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            MSG_TYPE,
            CXL_REJ_RESPONSE_TO,
            CXL_REJ_REASON,
            REJECT_TEXT,
            TRADE_PLATFORM
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'US_EXECUTION_REPORT' AS source_eng_tab_name
	    ,'{execution_date}' as ds 
	FROM  sahm_ods.ods_ksa_oms_us_execution_report_di 
	      
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()