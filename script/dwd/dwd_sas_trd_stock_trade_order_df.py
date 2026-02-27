#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_stock_trade_order_df.py
# 程序版本 : V1.00
# Date    : 2023-11-23 15:32:19.814990
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_oms_stock_trade_order_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_trd_stock_trade_order_df"
    source_table = "sahm_ods.ods_ksa_oms_stock_trade_order_di"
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

    # --  每天增量数据
    inc_sql = f"""
        SELECT
            ID,
            substr(account_owner_id ,2) as client_id,
            substr(asset_account_id,2) as fund_account,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            COALESCE(c0.currency, money_type) as currency ,
            BRANCH_ID,
            STOCK_ID,
            STOCK_CODE,
            STOCK_NAME,
            QUANTITY_SHARE,
            ENTRUST_PRICE,
            BUY_OR_SELL,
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
            TRADE_STATUS,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            TO_RELATE_ID,
            TO_RELATE_TYPE,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            ACCOUNT_EXECUTIVE,
            ENTRUST_ID_IN_MARKET,
            ENTRUST_ID_ON_ROAD,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            CANCEL_ENTRUST_ID,
            SYS_PROCESS_STATUS,
            AE_USER_ID,
            MARKET,
            ORDER_SEQ,
            TRADE_PLATFORM,
            LOGIN_ID,
            PARTY_ID,
            COUNTER_PARTY_ID,
            INTERNAL_CROSS,
            STOCK_TYPE,
            INVESTOR_ID,
            COMPLIANCE_ID,
            SUCCESS_AMOUNT,
            FROM_SOURCE_SUB_ID,
            ADVISER_ID,
            TIME_IN_FORCE,
            EXPIRE_DAY,
            FIRST_TRADE_DATE,
            STOP_PRICE,
            BUYIN_DIRECTION,
            BUYIN_BOARD,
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
            ,'STOCK_TRADE_ORDER' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_oms_stock_trade_order_di 
              
         as ods 
 LEFT JOIN currency_config c0 
 ON ods.money_type = c0.money_type_code 
WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_stock_trade_order_df  
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.FUND_ACCOUNT, hst.FUND_ACCOUNT )  AS FUND_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.BRANCH_ID, hst.BRANCH_ID )  AS BRANCH_ID
            ,IF(inc.id IS NOT NULL, inc.STOCK_ID, hst.STOCK_ID )  AS STOCK_ID
            ,IF(inc.id IS NOT NULL, inc.STOCK_CODE, hst.STOCK_CODE )  AS STOCK_CODE
            ,IF(inc.id IS NOT NULL, inc.STOCK_NAME, hst.STOCK_NAME )  AS STOCK_NAME
            ,IF(inc.id IS NOT NULL, inc.QUANTITY_SHARE, hst.QUANTITY_SHARE )  AS QUANTITY_SHARE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_PRICE, hst.ENTRUST_PRICE )  AS ENTRUST_PRICE
            ,IF(inc.id IS NOT NULL, inc.BUY_OR_SELL, hst.BUY_OR_SELL )  AS BUY_OR_SELL
            ,IF(inc.id IS NOT NULL, inc.PRICE_ENTRUST_LIMIT, hst.PRICE_ENTRUST_LIMIT )  AS PRICE_ENTRUST_LIMIT
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_CODE, hst.ACCOUNT_OWNER_CODE )  AS ACCOUNT_OWNER_CODE
            ,IF(inc.id IS NOT NULL, inc.ASSET_ACCOUNT_ID, hst.ASSET_ACCOUNT_ID )  AS ASSET_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.ASSET_ACCOUNT_CODE, hst.ASSET_ACCOUNT_CODE )  AS ASSET_ACCOUNT_CODE
            ,IF(inc.id IS NOT NULL, inc.HOLDER_ID, hst.HOLDER_ID )  AS HOLDER_ID
            ,IF(inc.id IS NOT NULL, inc.HOLDER_CODE, hst.HOLDER_CODE )  AS HOLDER_CODE
            ,IF(inc.id IS NOT NULL, inc.MONEY_TYPE, hst.MONEY_TYPE )  AS MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.SUCCESS_QUANTITY_SHARE, hst.SUCCESS_QUANTITY_SHARE )  AS SUCCESS_QUANTITY_SHARE
            ,IF(inc.id IS NOT NULL, inc.SUCCESS_PRICE, hst.SUCCESS_PRICE )  AS SUCCESS_PRICE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_TIME, hst.ENTRUST_TIME )  AS ENTRUST_TIME
            ,IF(inc.id IS NOT NULL, inc.TRADE_STATUS, hst.TRADE_STATUS )  AS TRADE_STATUS
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_ID, hst.FROM_SOURCE_ID )  AS FROM_SOURCE_ID
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_TYPE, hst.FROM_SOURCE_TYPE )  AS FROM_SOURCE_TYPE
            ,IF(inc.id IS NOT NULL, inc.TO_RELATE_ID, hst.TO_RELATE_ID )  AS TO_RELATE_ID
            ,IF(inc.id IS NOT NULL, inc.TO_RELATE_TYPE, hst.TO_RELATE_TYPE )  AS TO_RELATE_TYPE
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_EXECUTIVE, hst.ACCOUNT_EXECUTIVE )  AS ACCOUNT_EXECUTIVE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_ID_IN_MARKET, hst.ENTRUST_ID_IN_MARKET )  AS ENTRUST_ID_IN_MARKET
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_ID_ON_ROAD, hst.ENTRUST_ID_ON_ROAD )  AS ENTRUST_ID_ON_ROAD
            ,IF(inc.id IS NOT NULL, inc.TRADE_DATE, hst.TRADE_DATE )  AS TRADE_DATE
            ,IF(inc.id IS NOT NULL, inc.CANCEL_ENTRUST_ID, hst.CANCEL_ENTRUST_ID )  AS CANCEL_ENTRUST_ID
            ,IF(inc.id IS NOT NULL, inc.SYS_PROCESS_STATUS, hst.SYS_PROCESS_STATUS )  AS SYS_PROCESS_STATUS
            ,IF(inc.id IS NOT NULL, inc.AE_USER_ID, hst.AE_USER_ID )  AS AE_USER_ID
            ,IF(inc.id IS NOT NULL, inc.MARKET, hst.MARKET )  AS MARKET
            ,IF(inc.id IS NOT NULL, inc.ORDER_SEQ, hst.ORDER_SEQ )  AS ORDER_SEQ
            ,IF(inc.id IS NOT NULL, inc.TRADE_PLATFORM, hst.TRADE_PLATFORM )  AS TRADE_PLATFORM
            ,IF(inc.id IS NOT NULL, inc.LOGIN_ID, hst.LOGIN_ID )  AS LOGIN_ID
            ,IF(inc.id IS NOT NULL, inc.PARTY_ID, hst.PARTY_ID )  AS PARTY_ID
            ,IF(inc.id IS NOT NULL, inc.COUNTER_PARTY_ID, hst.COUNTER_PARTY_ID )  AS COUNTER_PARTY_ID
            ,IF(inc.id IS NOT NULL, inc.INTERNAL_CROSS, hst.INTERNAL_CROSS )  AS INTERNAL_CROSS
            ,IF(inc.id IS NOT NULL, inc.STOCK_TYPE, hst.STOCK_TYPE )  AS STOCK_TYPE
            ,IF(inc.id IS NOT NULL, inc.INVESTOR_ID, hst.INVESTOR_ID )  AS INVESTOR_ID
            ,IF(inc.id IS NOT NULL, inc.COMPLIANCE_ID, hst.COMPLIANCE_ID )  AS COMPLIANCE_ID
            ,IF(inc.id IS NOT NULL, inc.SUCCESS_AMOUNT, hst.SUCCESS_AMOUNT )  AS SUCCESS_AMOUNT
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_SUB_ID, hst.FROM_SOURCE_SUB_ID )  AS FROM_SOURCE_SUB_ID
            ,IF(inc.id IS NOT NULL, inc.ADVISER_ID, hst.ADVISER_ID )  AS ADVISER_ID
            ,IF(inc.id IS NOT NULL, inc.TIME_IN_FORCE, hst.TIME_IN_FORCE )  AS TIME_IN_FORCE
            ,IF(inc.id IS NOT NULL, inc.EXPIRE_DAY, hst.EXPIRE_DAY )  AS EXPIRE_DAY
            ,IF(inc.id IS NOT NULL, inc.FIRST_TRADE_DATE, hst.FIRST_TRADE_DATE )  AS FIRST_TRADE_DATE
            ,IF(inc.id IS NOT NULL, inc.STOP_PRICE, hst.STOP_PRICE )  AS STOP_PRICE
            ,IF(inc.id IS NOT NULL, inc.BUYIN_DIRECTION, hst.BUYIN_DIRECTION )  AS BUYIN_DIRECTION
            ,IF(inc.id IS NOT NULL, inc.BUYIN_BOARD, hst.BUYIN_BOARD )  AS BUYIN_BOARD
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

    FROM sahm_dwd.dwd_sas_trd_stock_trade_order_df hst 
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