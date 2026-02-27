#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_stock_trade_entrust_di.py
# 程序版本 : V1.00
# Date    : 2023-11-05 13:02:07.997758
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_oms_stock_trade_entrust_di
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
    target_table = "sahm_dwd.dwd_sas_trd_stock_trade_entrust_di"
    source_table = "sahm_ods.ods_ksa_oms_stock_trade_entrust_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()

    # 创建币种配置表视图
    currency_config_sql = """
    SELECT entry_value as money_type_code, entry_key as currency
    FROM sahm_dwd.dwd_sa_pub_sys_dict_entry_df
    WHERE entry_catalog_code = 11002 AND active = 1
    """
    spark.sql(currency_config_sql).createOrReplaceTempView("currency_config")
    # 分区表初始化时，删除所有分区,spark SQL 只能一个一个分区删除
    if sync_type == 'init' and target_table.endswith('_di'):
        tb_partitions = spark.sql(f'show partitions {target_table}').collect()
        for tb_partition in tb_partitions:
            print(f'删除分区：{tb_partition.partition}')
            pt_date = tb_partition.partition.replace('ds=', '')
            spark.sql(f"alter table {target_table} drop if exists partition(ds='{pt_date}')")
    sql = f"""
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_stock_trade_entrust_di 
	SELECT
	    ID,
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            COALESCE(c0.currency, money_type) as currency ,
            ORDER_ID,
            ORDER_ID_TO_PARTY,
            GATEWAY_OUT_MSG_ID,
            ORDER_ID_FROM_PARTY,
            ORIGIN_ORDER_ID_TO_PARTY,
            ORIGIN_ORDER_ID_FROM_PARTY,
            STOCK_ID,
            STOCK_CODE,
            ENTRUST_TYPE,
            QUANTITY_SHARE,
            ENTRUST_PRICE,
            BUY_OR_SELL,
            ORDER_TYPE,
            PRICE_ENTRUST_LIMIT,
            ACCOUNT_OWNER_ID,
            ACCOUNT_OWNER_CODE,
            ASSET_ACCOUNT_ID,
            ASSET_ACCOUNT_CODE,
            HOLDER_ID,
            HOLDER_CODE,
            MONEY_TYPE,
            SUCCESS_QUANTITY_SHARE,
            SUCCESS_PRICE,
            ENTRUST_TIME,
            REPORT_TIME,
            STATUS,
            STATUS_CHANGED_TIME,
            STATUS_REDO_COUNT_DOWN,
            NEXT_REDO_TIME,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            ACCOUNT_EXECUTIVE,
            PARTY_ID,
            GATEWAY_CLIENT,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            SEND_FIX_TIMER,
            ENTRUST_WAY,
            STOCK_NAME,
            AE_USER_ID,
            MARKET,
            TRADE_PLATFORM,
            LOGIN_ID,
            USER_IP1,
            USER_IP2,
            USER_MACHINE_ID,
            USER_MACHINE_TRACE_ID,
            USER_MAC_ADDR,
            COUNTER_PARTY_ID,
            INTERNAL_CROSS,
            STOCK_TYPE,
            INVESTOR_ID,
            COMPLIANCE_ID,
            SUCCESS_AMOUNT,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            FROM_SOURCE_SUB_ID,
            ADVISER_ID,
            FREEZE_STATUS,
            TIME_IN_FORCE,
            EXPIRE_DAY,
            FIRST_TRADE_DATE,
            STOP_PRICE,
            BUYIN_BOARD,
            BUYIN_DIRECTION
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'STOCK_TRADE_ENTRUST' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_oms_stock_trade_entrust_di 
	      
	 as ods 
 LEFT JOIN currency_config c0 
 ON ods.money_type = c0.money_type_code 
WHERE ds='{ods_partition}' 
"""
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'ods写入dwdsql：\n{sql}')
    spark.sql(sql)


if __name__ == '__main__':
    main()