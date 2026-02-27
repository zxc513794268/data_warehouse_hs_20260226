#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_ast_stock_holding_log_di.py
# 程序版本 : V1.00
# Date    : 2023-11-05 12:59:25.935542
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_stock_holding_log_di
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
    target_table = "sahm_dwd.dwd_sas_ast_stock_holding_log_di"
    source_table = "sahm_ods.ods_ksa_broker_stock_holding_log_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_ast_stock_holding_log_di 
	SELECT
	    ID,
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            COALESCE(c0.currency, money_type) as currency ,
            ASSET_ACCOUNT_ID,
            ACCOUNT_OWNER_ID,
            STOCK_CODE,
            STOCK_ID,
            STOCK_NAME,
            TRANSFER_DIRECTION,
            QUANTITY_SHARE,
            QUANTITY_LOT,
            TRADE_PRICE,
            END_HOLDING_BALANCE_SHARE,
            END_TRADE_FREEZE_BALANCE_SHARE,
            END_TODAY_TRADE_BUY_SHARE,
            END_TODAY_TRADE_SELL_SHARE,
            END_OTHER_FREEZE_BALANCE_SHARE,
            END_LAW_FREEZE_BALANCE_SHARE,
            END_BALANCE_SHARE_COST_PRICE,
            TRANSFER_BIZ_TYPE,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            TRADE_TIME,
            STATUS,
            VERIFY_MD5,
            MONEY_TYPE,
            STOCK_TYPE,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            HOLDING_ITEM,
            HOLDING_LEAF_ITEM,
            END_INFLATED_SHARE,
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
            BFO_BALANCE_SHARE_COST_PRICE,
            BFO_FIRST_HOLDING_DATE,
            BFO_LAST_HOLDING_DATE,
            END_FIRST_HOLDING_DATE,
            END_LAST_HOLDING_DATE
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'STOCK_HOLDING_LOG' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_broker_stock_holding_log_di 
	      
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