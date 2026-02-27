#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_us_trade_order_df.py
# 程序版本 : V1.00
# Date    : 2023-11-23 15:32:27.659495
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_oms_us_trade_order_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_trd_us_trade_order_df"
    source_table = "sahm_ods.ods_ksa_oms_us_trade_order_di"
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
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            BRANCH_ID,
            ACCOUNT_OWNER_ID,
            ACCOUNT_OWNER_CODE,
            ASSET_ACCOUNT_ID,
            ASSET_ACCOUNT_CODE,
            HOLDER_ID,
            HOLDER_CODE,
            SECURITY_ID as STOCK_ID,
            SYMBOL as STOCK_CODE,
            SECURITY_NAME as STOCK_NAME,
            LOCAL_ORDER_TYPE,
            SIDE,
            CURRENCY,
            QUANTITY,
            PRICE,
            CONDITION_ORDER_ITEM,
            CUMULATIVE_QUANTITY,
            AVERAGE_PRICE,
            TRADE_STATUS,
            ENTRUST_TIME,
            ACCOUNT_EXECUTIVE,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            STOP_PRICE,
            ENTRUST_ID_IN_MARKET,
            ENTRUST_ID_ON_ROAD,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            CANCEL_ENTRUST_ID,
            SYS_PROCESS_STATUS,
            AE_USER_ID,
            SECURITY_TYPE as STOCK_TYPE,
            ORDER_SEQ,
            TRADE_PLATFORM,
            LOGIN_ID,
            BEFORE_AND_AFTER_SUPPORT,
            COMPLIANCE_ID,
            CUMULATIVE_AMOUNT,
            FROM_SOURCE_SUB_ID,
            ADVISER_ID,
            US_EXCHANGE,
            ENTRUST_TYPE,
            ENTRUST_STATUS,
            ORDER_STATUS,
            ORDER_ATTRIBUTES,
            REPLACE_ATTRIBUTES,
            ORDER_FEE,
            VERSION
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'US_TRADE_ORDER' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_oms_us_trade_order_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_us_trade_order_df  
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.FUND_ACCOUNT, hst.FUND_ACCOUNT )  AS FUND_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.BRANCH_ID, hst.BRANCH_ID )  AS BRANCH_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_CODE, hst.ACCOUNT_OWNER_CODE )  AS ACCOUNT_OWNER_CODE
            ,IF(inc.id IS NOT NULL, inc.ASSET_ACCOUNT_ID, hst.ASSET_ACCOUNT_ID )  AS ASSET_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.ASSET_ACCOUNT_CODE, hst.ASSET_ACCOUNT_CODE )  AS ASSET_ACCOUNT_CODE
            ,IF(inc.id IS NOT NULL, inc.HOLDER_ID, hst.HOLDER_ID )  AS HOLDER_ID
            ,IF(inc.id IS NOT NULL, inc.HOLDER_CODE, hst.HOLDER_CODE )  AS HOLDER_CODE
            ,IF(inc.id IS NOT NULL, inc.STOCK_ID, hst.STOCK_ID )  AS STOCK_ID
            ,IF(inc.id IS NOT NULL, inc.STOCK_CODE, hst.STOCK_CODE )  AS STOCK_CODE
            ,IF(inc.id IS NOT NULL, inc.STOCK_NAME, hst.STOCK_NAME )  AS STOCK_NAME
            ,IF(inc.id IS NOT NULL, inc.LOCAL_ORDER_TYPE, hst.LOCAL_ORDER_TYPE )  AS LOCAL_ORDER_TYPE
            ,IF(inc.id IS NOT NULL, inc.SIDE, hst.SIDE )  AS SIDE
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.QUANTITY, hst.QUANTITY )  AS QUANTITY
            ,IF(inc.id IS NOT NULL, inc.PRICE, hst.PRICE )  AS PRICE
            ,IF(inc.id IS NOT NULL, inc.CONDITION_ORDER_ITEM, hst.CONDITION_ORDER_ITEM )  AS CONDITION_ORDER_ITEM
            ,IF(inc.id IS NOT NULL, inc.CUMULATIVE_QUANTITY, hst.CUMULATIVE_QUANTITY )  AS CUMULATIVE_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.AVERAGE_PRICE, hst.AVERAGE_PRICE )  AS AVERAGE_PRICE
            ,IF(inc.id IS NOT NULL, inc.TRADE_STATUS, hst.TRADE_STATUS )  AS TRADE_STATUS
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_TIME, hst.ENTRUST_TIME )  AS ENTRUST_TIME
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_EXECUTIVE, hst.ACCOUNT_EXECUTIVE )  AS ACCOUNT_EXECUTIVE
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_ID, hst.FROM_SOURCE_ID )  AS FROM_SOURCE_ID
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_TYPE, hst.FROM_SOURCE_TYPE )  AS FROM_SOURCE_TYPE
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.STOP_PRICE, hst.STOP_PRICE )  AS STOP_PRICE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_ID_IN_MARKET, hst.ENTRUST_ID_IN_MARKET )  AS ENTRUST_ID_IN_MARKET
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_ID_ON_ROAD, hst.ENTRUST_ID_ON_ROAD )  AS ENTRUST_ID_ON_ROAD
            ,IF(inc.id IS NOT NULL, inc.TRADE_DATE, hst.TRADE_DATE )  AS TRADE_DATE
            ,IF(inc.id IS NOT NULL, inc.CANCEL_ENTRUST_ID, hst.CANCEL_ENTRUST_ID )  AS CANCEL_ENTRUST_ID
            ,IF(inc.id IS NOT NULL, inc.SYS_PROCESS_STATUS, hst.SYS_PROCESS_STATUS )  AS SYS_PROCESS_STATUS
            ,IF(inc.id IS NOT NULL, inc.AE_USER_ID, hst.AE_USER_ID )  AS AE_USER_ID
            ,IF(inc.id IS NOT NULL, inc.STOCK_TYPE, hst.STOCK_TYPE )  AS STOCK_TYPE
            ,IF(inc.id IS NOT NULL, inc.ORDER_SEQ, hst.ORDER_SEQ )  AS ORDER_SEQ
            ,IF(inc.id IS NOT NULL, inc.TRADE_PLATFORM, hst.TRADE_PLATFORM )  AS TRADE_PLATFORM
            ,IF(inc.id IS NOT NULL, inc.LOGIN_ID, hst.LOGIN_ID )  AS LOGIN_ID
            ,IF(inc.id IS NOT NULL, inc.BEFORE_AND_AFTER_SUPPORT, hst.BEFORE_AND_AFTER_SUPPORT )  AS BEFORE_AND_AFTER_SUPPORT
            ,IF(inc.id IS NOT NULL, inc.COMPLIANCE_ID, hst.COMPLIANCE_ID )  AS COMPLIANCE_ID
            ,IF(inc.id IS NOT NULL, inc.CUMULATIVE_AMOUNT, hst.CUMULATIVE_AMOUNT )  AS CUMULATIVE_AMOUNT
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_SUB_ID, hst.FROM_SOURCE_SUB_ID )  AS FROM_SOURCE_SUB_ID
            ,IF(inc.id IS NOT NULL, inc.ADVISER_ID, hst.ADVISER_ID )  AS ADVISER_ID
            ,IF(inc.id IS NOT NULL, inc.US_EXCHANGE, hst.US_EXCHANGE )  AS US_EXCHANGE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_TYPE, hst.ENTRUST_TYPE )  AS ENTRUST_TYPE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_STATUS, hst.ENTRUST_STATUS )  AS ENTRUST_STATUS
            ,IF(inc.id IS NOT NULL, inc.ORDER_STATUS, hst.ORDER_STATUS )  AS ORDER_STATUS
            ,IF(inc.id IS NOT NULL, inc.ORDER_ATTRIBUTES, hst.ORDER_ATTRIBUTES )  AS ORDER_ATTRIBUTES
            ,IF(inc.id IS NOT NULL, inc.REPLACE_ATTRIBUTES, hst.REPLACE_ATTRIBUTES )  AS REPLACE_ATTRIBUTES
            ,IF(inc.id IS NOT NULL, inc.ORDER_FEE, hst.ORDER_FEE )  AS ORDER_FEE
            ,IF(inc.id IS NOT NULL, inc.VERSION, hst.VERSION )  AS VERSION
            ,IF(inc.id IS NOT NULL, inc.load_time, hst.load_time )  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_trd_us_trade_order_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()