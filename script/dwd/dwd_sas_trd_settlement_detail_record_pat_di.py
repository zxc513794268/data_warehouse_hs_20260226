#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_settlement_detail_record_pat_di.py
# 程序版本 : V1.00
# Date    : 2023-11-05 13:12:55.632477
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_settle_settlement_detail_record_pat_di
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
    target_table = "sahm_dwd.dwd_sas_trd_settlement_detail_record_pat_di"
    source_table = "sahm_ods.ods_ksa_settle_settlement_detail_record_pat_di"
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
	INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_settlement_detail_record_pat_di 
	SELECT
	    ID,
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            COALESCE(c0.currency, money_type) as currency ,
            TRADE_TYPE,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            FROM_SOURCE_ID,
            MARKET,
            TRADE_PLATFORM,
            BSS_ORDER_ID,
            BSS_SUCCESS_ID,
            DVP_SEQUENCE_NUMBER,
            INTENT_SETTLEMENT_DATE,
            ACCOUNT_OWNER_ID,
            ASSET_ACCOUNT_ID,
            ENTRUST_SIDE,
            SECURITY_ID as STOCK_ID,
            SECURITY_CODE as STOCK_CODE,
            QUANTITY,
            PARTY_SETTLE_QUANTITY,
            PRICE,
            AMOUNT,
            NET_AMOUNT,
            FEE_AMOUNT,
            MONEY_TYPE,
            SETTLEMENT_DATE,
            SETTLEMENT_STATUS,
            TRADE_VIEW_ID,
            FARE0,
            FARE1,
            FARE2,
            FARE3,
            FARE4,
            FARE5,
            FARE6,
            FARE7,
            FARE8,
            FARE9,
            FAREX,
            FAREY,
            SETTLE_AMOUNT,
            SETTLE_NET_AMOUNT,
            SETTLE_FEE_AMOUNT,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            BUYIN_BOARD,
            BUYIN_DIRECTION,
            STATUS
        ,CURRENT_TIMESTAMP as load_time
        ,'{db_var}' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'SETTLEMENT_DETAIL_RECORD_PAT' AS source_eng_tab_name
	    ,from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') 
	FROM  sahm_ods.ods_ksa_settle_settlement_detail_record_pat_di 
	      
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