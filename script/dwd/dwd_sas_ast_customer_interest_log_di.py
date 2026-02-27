#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_ast_customer_interest_log_di.py
# 程序版本 : V1.00
# Date    : 2023-11-05 12:58:54.058358
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_customer_interest_log_di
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
    target_table = "sahm_dwd.dwd_sas_ast_customer_interest_log_di"
    source_table = "sahm_ods.ods_ksa_broker_customer_interest_log_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_ast_customer_interest_log_di 
	SELECT
	    ID,
            substr(account_owner_id ,2) as client_id,
            base_money_account_id as fund_account,
            COALESCE(c0.currency, money_type) as currency ,
            ACCOUNT_OWNER_ID,
            MONEY_TYPE,
            AUTO_PRINCIPAL,
            AUTO_INTEREST,
            AUTO_PENALTY,
            ADJUST_PRINCIPAL,
            ADJUST_INTEREST,
            ADJUST_PENALTY,
            OPERATOR_ACCOUNT,
            ADJUST_FLAG,
            from_unixtime(unix_timestamp(occur_date,'yyyyMMdd'),'yyyy-MM-dd') as occur_date ,
            STATUS,
            FEATURES,
            VERIFY_MD5,
            CREATE_TIME,
            UPDATE_TIME,
            AUTO_SHORT_PENALTY,
            ADJUST_SHORT_PENALTY,
            MULTIPLIER,
            ACCOUNT_OWNER_NAME,
            ACCOUNT_CATEGORY,
            RATE_ID,
            RATE_CODE,
            INTEREST_DAYS,
            from_unixtime(unix_timestamp(clear_date,'yyyyMMdd'),'yyyy-MM-dd') as clear_date ,
            AMOUNT_IN_MORTGAGE,
            AMOUNT_IN_MARKET,
            AMOUNT_OUT_MARKET,
            PENALTY_IN_MORTGAGE,
            PENALTY_IN_MARKET,
            PENALTY_OUT_MARKET,
            RATE_NAME,
            ADJUST_BALANCE_LOG_DATE,
            NOTES,
            BASE_MONEY_ACCOUNT_ID,
            FLAG_BIT
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'CUSTOMER_INTEREST_LOG' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(occur_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_broker_customer_interest_log_di 
	      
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