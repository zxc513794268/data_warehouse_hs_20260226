#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_var_us_option_info_di.py
# 程序版本 : V1.00
# Date    : 2024-08-26 05:59:36.001772
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_us_option_info_di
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
    target_table = "sahm_dwd.dwd_sas_var_us_option_info_di"
    source_table = "sahm_ods.ods_ksa_broker_us_option_info_di"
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
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            COALESCE(c0.currency, money_type) as currency ,
            OPTION_NAME,
            OPTION_SYMBOL,
            OPTION_TYPE,
            MONEY_TYPE,
            UNDERLYING_SECURITY,
            STRIKE_PRICE,
            CONTRACT_SIZE,
            PRODUCT_TYPE,
            SETTLEMENT_TYPE,
            EXERCISE_TYPE,
            STATUS,
            BUY_SELL_FLAG,
            ISIN,
            VERIFY_MD5,
            DELETE_FLAG,
            VERSION,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            MARKET,
            PLATE_TYPE,
            LAST_PREMIUM,
            TIME_VALUE,
            TRADE_QTY,
            SUSPEND_DAYS,
            TAX_FLAG,
            PRICE_STEP,
            EXPIRATION_DATE,
            LAST_TRADING_DATE,
            SUSPEND_DATE,
            DELIVERY_SECURITY_ID,
            DELIVERY_SECURITY_CODE,
            DELIVERY_QUANTITY,
            DELIVERY_AMOUNT,
            DUE_DAYS,
            EXPIRATION_TYPE,
            SETTLEMENT_TICKER,
            SETTLEMENT_DATE_TYPE,
            TICK_SIZE
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'US_OPTION_INFO' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_broker_us_option_info_di 
              
         as ods 
 LEFT JOIN currency_config c0 
 ON ods.money_type = c0.money_type_code 
WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_var_us_option_info_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.OPTION_NAME, hst.OPTION_NAME )  AS OPTION_NAME
            ,IF(inc.id IS NOT NULL, inc.OPTION_SYMBOL, hst.OPTION_SYMBOL )  AS OPTION_SYMBOL
            ,IF(inc.id IS NOT NULL, inc.OPTION_TYPE, hst.OPTION_TYPE )  AS OPTION_TYPE
            ,IF(inc.id IS NOT NULL, inc.MONEY_TYPE, hst.MONEY_TYPE )  AS MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.UNDERLYING_SECURITY, hst.UNDERLYING_SECURITY )  AS UNDERLYING_SECURITY
            ,IF(inc.id IS NOT NULL, inc.STRIKE_PRICE, hst.STRIKE_PRICE )  AS STRIKE_PRICE
            ,IF(inc.id IS NOT NULL, inc.CONTRACT_SIZE, hst.CONTRACT_SIZE )  AS CONTRACT_SIZE
            ,IF(inc.id IS NOT NULL, inc.PRODUCT_TYPE, hst.PRODUCT_TYPE )  AS PRODUCT_TYPE
            ,IF(inc.id IS NOT NULL, inc.SETTLEMENT_TYPE, hst.SETTLEMENT_TYPE )  AS SETTLEMENT_TYPE
            ,IF(inc.id IS NOT NULL, inc.EXERCISE_TYPE, hst.EXERCISE_TYPE )  AS EXERCISE_TYPE
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.BUY_SELL_FLAG, hst.BUY_SELL_FLAG )  AS BUY_SELL_FLAG
            ,IF(inc.id IS NOT NULL, inc.ISIN, hst.ISIN )  AS ISIN
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.DELETE_FLAG, hst.DELETE_FLAG )  AS DELETE_FLAG
            ,IF(inc.id IS NOT NULL, inc.VERSION, hst.VERSION )  AS VERSION
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.MARKET, hst.MARKET )  AS MARKET
            ,IF(inc.id IS NOT NULL, inc.PLATE_TYPE, hst.PLATE_TYPE )  AS PLATE_TYPE
            ,IF(inc.id IS NOT NULL, inc.LAST_PREMIUM, hst.LAST_PREMIUM )  AS LAST_PREMIUM
            ,IF(inc.id IS NOT NULL, inc.TIME_VALUE, hst.TIME_VALUE )  AS TIME_VALUE
            ,IF(inc.id IS NOT NULL, inc.TRADE_QTY, hst.TRADE_QTY )  AS TRADE_QTY
            ,IF(inc.id IS NOT NULL, inc.SUSPEND_DAYS, hst.SUSPEND_DAYS )  AS SUSPEND_DAYS
            ,IF(inc.id IS NOT NULL, inc.TAX_FLAG, hst.TAX_FLAG )  AS TAX_FLAG
            ,IF(inc.id IS NOT NULL, inc.PRICE_STEP, hst.PRICE_STEP )  AS PRICE_STEP
            ,IF(inc.id IS NOT NULL, inc.EXPIRATION_DATE, hst.EXPIRATION_DATE )  AS EXPIRATION_DATE
            ,IF(inc.id IS NOT NULL, inc.LAST_TRADING_DATE, hst.LAST_TRADING_DATE )  AS LAST_TRADING_DATE
            ,IF(inc.id IS NOT NULL, inc.SUSPEND_DATE, hst.SUSPEND_DATE )  AS SUSPEND_DATE
            ,IF(inc.id IS NOT NULL, inc.DELIVERY_SECURITY_ID, hst.DELIVERY_SECURITY_ID )  AS DELIVERY_SECURITY_ID
            ,IF(inc.id IS NOT NULL, inc.DELIVERY_SECURITY_CODE, hst.DELIVERY_SECURITY_CODE )  AS DELIVERY_SECURITY_CODE
            ,IF(inc.id IS NOT NULL, inc.DELIVERY_QUANTITY, hst.DELIVERY_QUANTITY )  AS DELIVERY_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.DELIVERY_AMOUNT, hst.DELIVERY_AMOUNT )  AS DELIVERY_AMOUNT
            ,IF(inc.id IS NOT NULL, inc.DUE_DAYS, hst.DUE_DAYS )  AS DUE_DAYS
            ,IF(inc.id IS NOT NULL, inc.EXPIRATION_TYPE, hst.EXPIRATION_TYPE )  AS EXPIRATION_TYPE
            ,IF(inc.id IS NOT NULL, inc.SETTLEMENT_TICKER, hst.SETTLEMENT_TICKER )  AS SETTLEMENT_TICKER
            ,IF(inc.id IS NOT NULL, inc.SETTLEMENT_DATE_TYPE, hst.SETTLEMENT_DATE_TYPE )  AS SETTLEMENT_DATE_TYPE
            ,IF(inc.id IS NOT NULL, inc.TICK_SIZE, hst.TICK_SIZE )  AS TICK_SIZE
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_var_us_option_info_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_var_us_option_info_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_var_us_option_info_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_var_us_option_info_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()