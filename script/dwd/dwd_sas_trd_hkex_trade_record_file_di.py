#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_trd_hkex_trade_record_file_di.py
# 程序版本 : V1.00
# Date    : 2023-12-19 12:11:27.148089
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_settle_hkex_trade_record_di
# 变更日志 :
# **************************************************************************************************
import datetime
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    pre_execution_date_dt = datetime.datetime.strptime(execution_date, '%Y-%m-%d') - datetime.timedelta(days=1)
    pre_execution_date = pre_execution_date_dt.strftime('%Y-%m-%d')
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_trd_hkex_trade_record_file_di"
    source_table = "sahm_ods.ods_ksa_settle_hkex_trade_record_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # 分区表初始化时，删除所有分区,spark SQL 只能一个一个分区删除
    if sync_type == 'init' and target_table.endswith('_di'):
        tb_partitions = spark.sql(f'show partitions {target_table}').collect()
        for tb_partition in tb_partitions:
            print(f'删除分区：{tb_partition.partition}')
            pt_date = tb_partition.partition.replace('ds=', '')
            spark.sql(f"alter table {target_table} drop if exists partition(ds='{pt_date}')")

    # --  每天增量数据
    inc_sql = f"""
        SELECT
            ID,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            FROM_SOURCE_TYPE,
            FROM_SOURCE_ID,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            TRADE_PLATFORM,
            BATCH,
            MARKET_TYPE,
            RECORD_TYPE,
            BROKER_NUMBER,
            STOCK_CODE,
            CURRENCY_CODE,
            STOCK_SHORT_NAME,
            BS_INDICATOR,
            TRANSACTION_TIME,
            QUANTITY,
            PRICE,
            CORRESPONDING_BROKER_NUMBER,
            CCASS_STOCK_INDICATOR,
            TRADE_CLASSIFICATION,
            TRADE_TYPE,
            DIRECT_INDICATOR,
            SETTLEMENT_TYPE,
            BROKER_REFERENCE,
            TRADE_REFERENCE_NUMBER,
            CLIENT_ACCOUNT,
            MARKET_CODE,
            BS_USER_ID,
            STATUS,
            FEATURES,
            FLAG_BIT,
            CREATE_TIME,
            UPDATE_TIME,
            VERIFY_MD5,
            MATCH_STATUS
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'HKEX_TRADE_RECORD' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_settle_hkex_trade_record_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_trd_hkex_trade_record_file_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_TYPE, hst.FROM_SOURCE_TYPE )  AS FROM_SOURCE_TYPE
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_ID, hst.FROM_SOURCE_ID )  AS FROM_SOURCE_ID
            ,IF(inc.id IS NOT NULL, inc.TRADE_DATE, hst.TRADE_DATE )  AS TRADE_DATE
            ,IF(inc.id IS NOT NULL, inc.TRADE_PLATFORM, hst.TRADE_PLATFORM )  AS TRADE_PLATFORM
            ,IF(inc.id IS NOT NULL, inc.BATCH, hst.BATCH )  AS BATCH
            ,IF(inc.id IS NOT NULL, inc.MARKET_TYPE, hst.MARKET_TYPE )  AS MARKET_TYPE
            ,IF(inc.id IS NOT NULL, inc.RECORD_TYPE, hst.RECORD_TYPE )  AS RECORD_TYPE
            ,IF(inc.id IS NOT NULL, inc.BROKER_NUMBER, hst.BROKER_NUMBER )  AS BROKER_NUMBER
            ,IF(inc.id IS NOT NULL, inc.STOCK_CODE, hst.STOCK_CODE )  AS STOCK_CODE
            ,IF(inc.id IS NOT NULL, inc.CURRENCY_CODE, hst.CURRENCY_CODE )  AS CURRENCY_CODE
            ,IF(inc.id IS NOT NULL, inc.STOCK_SHORT_NAME, hst.STOCK_SHORT_NAME )  AS STOCK_SHORT_NAME
            ,IF(inc.id IS NOT NULL, inc.BS_INDICATOR, hst.BS_INDICATOR )  AS BS_INDICATOR
            ,IF(inc.id IS NOT NULL, inc.TRANSACTION_TIME, hst.TRANSACTION_TIME )  AS TRANSACTION_TIME
            ,IF(inc.id IS NOT NULL, inc.QUANTITY, hst.QUANTITY )  AS QUANTITY
            ,IF(inc.id IS NOT NULL, inc.PRICE, hst.PRICE )  AS PRICE
            ,IF(inc.id IS NOT NULL, inc.CORRESPONDING_BROKER_NUMBER, hst.CORRESPONDING_BROKER_NUMBER )  AS CORRESPONDING_BROKER_NUMBER
            ,IF(inc.id IS NOT NULL, inc.CCASS_STOCK_INDICATOR, hst.CCASS_STOCK_INDICATOR )  AS CCASS_STOCK_INDICATOR
            ,IF(inc.id IS NOT NULL, inc.TRADE_CLASSIFICATION, hst.TRADE_CLASSIFICATION )  AS TRADE_CLASSIFICATION
            ,IF(inc.id IS NOT NULL, inc.TRADE_TYPE, hst.TRADE_TYPE )  AS TRADE_TYPE
            ,IF(inc.id IS NOT NULL, inc.DIRECT_INDICATOR, hst.DIRECT_INDICATOR )  AS DIRECT_INDICATOR
            ,IF(inc.id IS NOT NULL, inc.SETTLEMENT_TYPE, hst.SETTLEMENT_TYPE )  AS SETTLEMENT_TYPE
            ,IF(inc.id IS NOT NULL, inc.BROKER_REFERENCE, hst.BROKER_REFERENCE )  AS BROKER_REFERENCE
            ,IF(inc.id IS NOT NULL, inc.TRADE_REFERENCE_NUMBER, hst.TRADE_REFERENCE_NUMBER )  AS TRADE_REFERENCE_NUMBER
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ACCOUNT, hst.CLIENT_ACCOUNT )  AS CLIENT_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.MARKET_CODE, hst.MARKET_CODE )  AS MARKET_CODE
            ,IF(inc.id IS NOT NULL, inc.BS_USER_ID, hst.BS_USER_ID )  AS BS_USER_ID
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME, hst.CREATE_TIME )  AS CREATE_TIME
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME, hst.UPDATE_TIME )  AS UPDATE_TIME
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.MATCH_STATUS, hst.MATCH_STATUS )  AS MATCH_STATUS
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_trd_hkex_trade_record_file_di where ds='{pre_execution_date}' ) hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    # 删除临时表
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_trd_hkex_trade_record_file_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_hkex_trade_record_file_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_trd_hkex_trade_record_file_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()