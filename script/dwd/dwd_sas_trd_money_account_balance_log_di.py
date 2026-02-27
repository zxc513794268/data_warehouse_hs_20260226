#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_money_account_balance_log_di.py
# 程序版本 : V1.00
# Date    : 2023-11-05 12:59:03.870752
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_money_account_balance_log_di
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
    target_table = "sahm_dwd.dwd_sas_trd_money_account_balance_log_di"
    source_table = "sahm_ods.ods_ksa_broker_money_account_balance_log_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_money_account_balance_log_di 
	SELECT
	    ID,
            substr(account_owner_id ,2) as client_id,
            base_money_account_id as fund_account,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            COALESCE(c0.currency, money_type) as currency ,
            ACCOUNT_OWNER_ID,
            MONEY_ACCOUNT_BALANCE_ID,
            MONEY_TYPE,
            END_MONEY_CURRENT_BALANCE,
            END_MONEY_OUT_FREEZE_AMOUNT,
            END_LAW_FREEZE_ASSET_BALANCE,
            END_OTHER_FREEZE_ASSET_BALANCE,
            END_MONEY_OUT_TODAY,
            END_MONEY_IN_TODAY,
            END_PENALTY,
            END_INFLATED_AMOUNT,
            TRANSFER_DIRECTION,
            TRANSFER_BIZ_TYPE,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            END_CREDIT_LIMIT,
            END_MARGIN_LIMIT,
            END_NEED_SETTLE_IN_FROM_PARTY,
            END_MONEY_HOLDING_BALANCE,
            BFO_MONEY_CURRENT_BALANCE,
            BFO_MONEY_OUT_FREEZE_AMOUNT,
            BFO_LAW_FREEZE_ASSET_BALANCE,
            BFO_OTHER_FREEZE_ASSET_BALANCE,
            BFO_MONEY_OUT_TODAY,
            BFO_MONEY_IN_TODAY,
            BFO_PENALTY,
            BFO_INFLATED_AMOUNT,
            BFO_CREDIT_LIMIT,
            BFO_MARGIN_LIMIT,
            BFO_NEED_SETTLE_IN_FROM_PARTY,
            BFO_MONEY_HOLDING_BALANCE,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            ADD_AMOUNT,
            OCCUR_TIME,
            FROM_SOURCE_SUB_ID,
            BFO_CREDIT_LIMIT_EXPIRY_DATE,
            END_CREDIT_LIMIT_EXPIRY_DATE,
            BFO_MARGIN_LIMIT_EXPIRY_DATE,
            END_MARGIN_LIMIT_EXPIRY_DATE,
            ENTRUST_WAY,
            OUR_ACCOUNT_SHORT_CODE,
            OUR_ACCOUNT_CODE_FROM_BANK,
            EFFECTIVE_DATE,
            NOTES,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            MARKET,
            OPERATOR_ID,
            OPERATOR_NAME,
            LOGIN_ID,
            STATUS,
            OTHER_BIZ_CODE,
            BIZ_DESC,
            BFO_SHORT_PENALTY,
            END_SHORT_PENALTY,
            BFO_THIRD_PARTY_BUY_POWER,
            END_THIRD_PARTY_BUY_POWER,
            BASE_MONEY_ACCOUNT_ID
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'MONEY_ACCOUNT_BALANCE_LOG' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_broker_money_account_balance_log_di 
	      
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