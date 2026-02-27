#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_ast_us_holding_log_di.py
# 程序版本 : V1.00
# Date    : 2023-11-05 12:59:35.829251
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_us_holding_log_di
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
    target_table = "sahm_dwd.dwd_sas_ast_us_holding_log_di"
    source_table = "sahm_ods.ods_ksa_broker_us_holding_log_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_ast_us_holding_log_di 
	SELECT
	    ID,
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            ACCOUNT_OWNER_ID,
            ASSET_ACCOUNT_ID,
            SYMBOL as STOCK_CODE,
            SECURITY_ID as STOCK_ID,
            SECURITY_NAME as STOCK_NAME,
            CURRENCY,
            TRANSFER_DIRECTION,
            QUANTITY,
            TRADE_PRICE,
            TRADE_TIME,
            END_HOLDING_BALANCE_SHARE,
            END_INFLATED_SHARE,
            END_TRADE_FREEZE_BALANCE_SHARE,
            END_TODAY_TRADE_BUY_SHARE,
            END_TODAY_TRADE_SELL_SHARE,
            END_OTHER_FREEZE_BALANCE_SHARE,
            END_LAW_FREEZE_BALANCE_SHARE,
            END_BALANCE_SHARE_COST_PRICE,
            TRANSFER_BIZ_TYPE,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            STATUS,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            END_NEED_SETTLE_IN_FROM_PARTY,
            END_CURRENT_SHARE,
            BFO_CURRENT_SHARE,
            BFO_HOLDING_BALANCE_SHARE,
            BFO_NEED_SETTLE_IN_FROM_PARTY,
            BFO_INFLATED_SHARE,
            BFO_TRADE_FREEZE_BALANCE_SHARE,
            BFO_TODAY_TRADE_BUY_SHARE,
            BFO_TODAY_TRADE_SELL_SHARE,
            BFO_OTHER_FREEZE_BALANCE_SHARE,
            BFO_LAW_FREEZE_BALANCE_SHARE,
            SECURITY_TYPE as STOCK_TYPE,
            TRADE_PLATFORM,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            ADD_SHARE,
            OCCUR_TIME,
            FROM_SOURCE_SUB_ID,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            OPERATOR_ID,
            OPERATOR_NAME,
            LOGIN_ID,
            OTHER_BIZ_CODE,
            BIZ_DESC,
            BFO_BALANCE_SHARE_COST_PRICE
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'US_HOLDING_LOG' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_broker_us_holding_log_di 
	      
	WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()