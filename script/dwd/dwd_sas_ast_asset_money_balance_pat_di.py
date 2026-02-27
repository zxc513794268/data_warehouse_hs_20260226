#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_ast_asset_money_balance_pat_di.py
# 程序版本 : V1.00
# Date    : 2023-11-05 12:59:45.753164
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_settle_asset_money_balance_pat_di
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
    target_table = "sahm_dwd.dwd_sas_ast_asset_money_balance_pat_di"
    source_table = "sahm_ods.ods_ksa_settle_asset_money_balance_pat_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_ast_asset_money_balance_pat_di 
	SELECT
	    ID,
            substr(account_owner_id ,2) as client_id,
            base_money_account_id as fund_account,
            COALESCE(c0.currency, money_type) as currency ,
            FROM_SOURCE_ID,
            ACCOUNT_OWNER_ID,
            MONEY_TYPE,
            MONEY_CURRENT_BALANCE,
            MONEY_OUT_FREEZE_AMOUNT,
            LAW_FREEZE_ASSET_BALANCE,
            OTHER_FREEZE_ASSET_BALANCE,
            MONEY_OUT_TODAY,
            MONEY_IN_TODAY,
            PENALTY,
            INFLATED_AMOUNT,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            CREDIT_LIMIT,
            MARGIN_LIMIT,
            CREDIT_LIMIT_EXPIRY_DATE,
            MARGIN_LIMIT_EXPIRY_DATE,
            NEED_SETTLE_IN_FROM_PARTY,
            MONEY_HOLDING_BALANCE,
            COST_FEE_TODAY,
            INTEREST_RATE_ID,
            SETTLE_T1_AMOUNT,
            SETTLE_T2_AMOUNT,
            TRADE_NETTING_AMOUNT,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            SHORT_PENALTY,
            CLEARING_CURRENT_BALANCE,
            THIRD_PARTY_BUY_POWER,
            BASE_MONEY_ACCOUNT_ID,
            MARGIN_TYPE,
            MARGIN_TRADE_LIMIT,
            MARGIN_CONTRACT_ID
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'ASSET_MONEY_BALANCE_PAT' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_settle_asset_money_balance_pat_di 
	      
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