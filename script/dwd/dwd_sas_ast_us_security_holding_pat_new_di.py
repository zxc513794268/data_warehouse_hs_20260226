#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_ast_us_security_holding_pat_new_di.py
# 程序版本 : V1.00
# Date    : 2023-12-28 08:49:58.376500
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_settle_us_security_holding_pat_new_di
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
    target_table = "sahm_dwd.dwd_sas_ast_us_security_holding_pat_new_di"
    source_table = "sahm_ods.ods_ksa_settle_us_security_holding_pat_new_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_ast_us_security_holding_pat_new_di 
	SELECT
	    ID,
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            COALESCE(c0.currency, money_type) as currency ,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            FROM_SOURCE_ID,
            ACCOUNT_OWNER_ID,
            ASSET_ACCOUNT_ID,
            SECURITY_CODE as STOCK_CODE,
            SECURITY_ID as STOCK_ID,
            SECURITY_NAME as STOCK_NAME,
            MONEY_TYPE,
            HOLDING_BALANCE_SHARE,
            INFLATED_SHARE,
            TRADE_FREEZE_BALANCE_SHARE,
            TODAY_TRADE_BUY_SHARE,
            TODAY_TRADE_SELL_SHARE,
            OTHER_FREEZE_BALANCE_SHARE,
            LAW_FREEZE_BALANCE_SHARE,
            BALANCE_SHARE_COST_PRICE,
            STATUS,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            NEED_SETTLE_IN_FROM_PARTY,
            CURRENT_SHARE,
            TOTAL_SELL_AMOUNT,
            TOTAL_BUY_AMOUNT,
            TOTAL_SELL_QTY,
            TOTAL_BUY_QTY,
            VERSION,
            BREAK_EVEN_PRICE,
            TOTAL_SELL_FEE,
            TOTAL_BUY_FEE,
            BREAK_EVEN_PRICE_FROM_SETTLE,
            VIEW_STATUS_BIT,
            SHORT_TOTAL_BUY_AMOUNT,
            SHORT_TOTAL_SELL_AMOUNT,
            SHORT_TOTAL_SELL_QTY,
            SHORT_TOTAL_BUY_QTY,
            SHORT_TOTAL_SELL_FEE,
            SHORT_TOTAL_BUY_FEE,
            SECURITY_TYPE as STOCK_TYPE,
            TRADE_PLATFORM,
            SETTLE_T1_SHARE,
            SETTLE_T2_SHARE,
            TRADE_NETTING_SHARE,
            PLATE,
            SECURITY_ENGLISH_NAME,
            MARKET_CAP,
            LAST_PRICE,
            MARGIN_RATIO,
            CREDIT_RATIO,
            FX_HK_RATE,
            MORTGAGE_VALUE,
            LAST_TRADE_DATE,
            POSITION_STATUS,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            INIT_MARGIN_AMOUNT,
            CURRENT_SHARE_AFTER_CLEARING,
            CUSTODIAN_ID,
            KEEP_MARGIN_AMOUNT,
            INIT_MARGIN_RATIO,
            INIT_MARGIN_ITEM,
            SECURITY_MORTGAGE_ITEM,
            KEEP_MARGIN_RATIO,
            FIRST_HOLDING_DATE,
            LAST_HOLDING_DATE,
            TOTAL_SELL_AMOUNT_AFTER_SETTLE,
            TOTAL_BUY_AMOUNT_AFTER_SETTLE,
            SHORT_TOTAL_SELL_AMOUNT_SETTLE,
            SHORT_TOTAL_BUY_AMOUNT_SETTLE,
            TRIGGER_TYPE,
            MAINTAIN_MARGIN_ITEM
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'US_SECURITY_HOLDING_PAT_NEW' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_settle_us_security_holding_pat_new_di 
	      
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