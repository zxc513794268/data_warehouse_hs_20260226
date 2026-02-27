#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_var_security_basic_info_di.py
# 程序版本 : V1.00
# Date    : 2023-12-19 12:10:49.902341
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_security_basic_info_di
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
    target_table = "sahm_dwd.dwd_sas_var_security_basic_info_di"
    source_table = "sahm_ods.ods_ksa_broker_security_basic_info_di"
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
            CODE,
            NAME,
            MARKET,
            TYPE,
            PLATE,
            MONEY_TYPE,
            ENGLISH_NAME,
            STATUS,
            CLOSE_PRICE,
            PER_HAND,
            PRICE_STEP,
            TOTAL_SHARE_CAPITAL,
            SUSPEND_DAYS,
            PAR_VALUE,
            ISIN,
            PRICE_CEILING,
            PRICE_FLOOR,
            MAX_QUANTITY,
            MIN_QUANTITY,
            ENTRUST_WAY,
            BUY_SELL_FLAG,
            FUND_BACK_FLAG,
            STOCK_BACK_FLAG,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            SHORT_NAME,
            NAME_GCCS,
            NAME_GB,
            CN_SPELL,
            CN_SPELL_ABBR,
            PRICE_CODE,
            MIN_PRICE,
            TOTAL_MARKET_VALUE,
            TRADE_QUANTITY,
            SHORT_SELL_FLAG,
            TAX_FLAG,
            MIN_TRADE_AMOUNT,
            MAX_TRADE_AMOUNT,
            CCASS_CODE,
            DELETE_FLAG,
            GREY_MARKET_FLAG,
            GREY_MARKET_DATE,
            ASSET_GRADE,
            UNDERLYING_CODE,
            REGISTER_PLACE,
            TAX_RATE,
            MARKET_DATE,
            SUSPEND_DATE,
            CAS_FLAG,
            POS_FLAG,
            SECURITY_CURRENCY,
            MARGIN_FLAG,
            INTER_PLACEMENT_FLAG,
            ARABIC_NAME,
            ARABIC_ABBR_NAME,
            TRADE_SECURITY_NAME,
            SHARIAH_FLAG,
            OTHER_FLAG
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'SECURITY_BASIC_INFO' AS source_eng_tab_name
            ,NIGHT_TRADING_STATUS
            ,ISSUE_PRICE
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_broker_security_basic_info_di 
              
         as ods 
 LEFT JOIN currency_config c0 
 ON ods.money_type = c0.money_type_code 
WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_var_security_basic_info_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.CODE, hst.CODE )  AS CODE
            ,IF(inc.id IS NOT NULL, inc.NAME, hst.NAME )  AS NAME
            ,IF(inc.id IS NOT NULL, inc.MARKET, hst.MARKET )  AS MARKET
            ,IF(inc.id IS NOT NULL, inc.TYPE, hst.TYPE )  AS TYPE
            ,IF(inc.id IS NOT NULL, inc.PLATE, hst.PLATE )  AS PLATE
            ,IF(inc.id IS NOT NULL, inc.MONEY_TYPE, hst.MONEY_TYPE )  AS MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.ENGLISH_NAME, hst.ENGLISH_NAME )  AS ENGLISH_NAME
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.CLOSE_PRICE, hst.CLOSE_PRICE )  AS CLOSE_PRICE
            ,IF(inc.id IS NOT NULL, inc.PER_HAND, hst.PER_HAND )  AS PER_HAND
            ,IF(inc.id IS NOT NULL, inc.PRICE_STEP, hst.PRICE_STEP )  AS PRICE_STEP
            ,IF(inc.id IS NOT NULL, inc.TOTAL_SHARE_CAPITAL, hst.TOTAL_SHARE_CAPITAL )  AS TOTAL_SHARE_CAPITAL
            ,IF(inc.id IS NOT NULL, inc.SUSPEND_DAYS, hst.SUSPEND_DAYS )  AS SUSPEND_DAYS
            ,IF(inc.id IS NOT NULL, inc.PAR_VALUE, hst.PAR_VALUE )  AS PAR_VALUE
            ,IF(inc.id IS NOT NULL, inc.ISIN, hst.ISIN )  AS ISIN
            ,IF(inc.id IS NOT NULL, inc.PRICE_CEILING, hst.PRICE_CEILING )  AS PRICE_CEILING
            ,IF(inc.id IS NOT NULL, inc.PRICE_FLOOR, hst.PRICE_FLOOR )  AS PRICE_FLOOR
            ,IF(inc.id IS NOT NULL, inc.MAX_QUANTITY, hst.MAX_QUANTITY )  AS MAX_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.MIN_QUANTITY, hst.MIN_QUANTITY )  AS MIN_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_WAY, hst.ENTRUST_WAY )  AS ENTRUST_WAY
            ,IF(inc.id IS NOT NULL, inc.BUY_SELL_FLAG, hst.BUY_SELL_FLAG )  AS BUY_SELL_FLAG
            ,IF(inc.id IS NOT NULL, inc.FUND_BACK_FLAG, hst.FUND_BACK_FLAG )  AS FUND_BACK_FLAG
            ,IF(inc.id IS NOT NULL, inc.STOCK_BACK_FLAG, hst.STOCK_BACK_FLAG )  AS STOCK_BACK_FLAG
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.SHORT_NAME, hst.SHORT_NAME )  AS SHORT_NAME
            ,IF(inc.id IS NOT NULL, inc.NAME_GCCS, hst.NAME_GCCS )  AS NAME_GCCS
            ,IF(inc.id IS NOT NULL, inc.NAME_GB, hst.NAME_GB )  AS NAME_GB
            ,IF(inc.id IS NOT NULL, inc.CN_SPELL, hst.CN_SPELL )  AS CN_SPELL
            ,IF(inc.id IS NOT NULL, inc.CN_SPELL_ABBR, hst.CN_SPELL_ABBR )  AS CN_SPELL_ABBR
            ,IF(inc.id IS NOT NULL, inc.PRICE_CODE, hst.PRICE_CODE )  AS PRICE_CODE
            ,IF(inc.id IS NOT NULL, inc.MIN_PRICE, hst.MIN_PRICE )  AS MIN_PRICE
            ,IF(inc.id IS NOT NULL, inc.TOTAL_MARKET_VALUE, hst.TOTAL_MARKET_VALUE )  AS TOTAL_MARKET_VALUE
            ,IF(inc.id IS NOT NULL, inc.TRADE_QUANTITY, hst.TRADE_QUANTITY )  AS TRADE_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.SHORT_SELL_FLAG, hst.SHORT_SELL_FLAG )  AS SHORT_SELL_FLAG
            ,IF(inc.id IS NOT NULL, inc.TAX_FLAG, hst.TAX_FLAG )  AS TAX_FLAG
            ,IF(inc.id IS NOT NULL, inc.MIN_TRADE_AMOUNT, hst.MIN_TRADE_AMOUNT )  AS MIN_TRADE_AMOUNT
            ,IF(inc.id IS NOT NULL, inc.MAX_TRADE_AMOUNT, hst.MAX_TRADE_AMOUNT )  AS MAX_TRADE_AMOUNT
            ,IF(inc.id IS NOT NULL, inc.CCASS_CODE, hst.CCASS_CODE )  AS CCASS_CODE
            ,IF(inc.id IS NOT NULL, inc.DELETE_FLAG, hst.DELETE_FLAG )  AS DELETE_FLAG
            ,IF(inc.id IS NOT NULL, inc.GREY_MARKET_FLAG, hst.GREY_MARKET_FLAG )  AS GREY_MARKET_FLAG
            ,IF(inc.id IS NOT NULL, inc.GREY_MARKET_DATE, hst.GREY_MARKET_DATE )  AS GREY_MARKET_DATE
            ,IF(inc.id IS NOT NULL, inc.ASSET_GRADE, hst.ASSET_GRADE )  AS ASSET_GRADE
            ,IF(inc.id IS NOT NULL, inc.UNDERLYING_CODE, hst.UNDERLYING_CODE )  AS UNDERLYING_CODE
            ,IF(inc.id IS NOT NULL, inc.REGISTER_PLACE, hst.REGISTER_PLACE )  AS REGISTER_PLACE
            ,IF(inc.id IS NOT NULL, inc.TAX_RATE, hst.TAX_RATE )  AS TAX_RATE
            ,IF(inc.id IS NOT NULL, inc.MARKET_DATE, hst.MARKET_DATE )  AS MARKET_DATE
            ,IF(inc.id IS NOT NULL, inc.SUSPEND_DATE, hst.SUSPEND_DATE )  AS SUSPEND_DATE
            ,IF(inc.id IS NOT NULL, inc.CAS_FLAG, hst.CAS_FLAG )  AS CAS_FLAG
            ,IF(inc.id IS NOT NULL, inc.POS_FLAG, hst.POS_FLAG )  AS POS_FLAG
            ,IF(inc.id IS NOT NULL, inc.SECURITY_CURRENCY, hst.SECURITY_CURRENCY )  AS SECURITY_CURRENCY
            ,IF(inc.id IS NOT NULL, inc.MARGIN_FLAG, hst.MARGIN_FLAG )  AS MARGIN_FLAG
            ,IF(inc.id IS NOT NULL, inc.INTER_PLACEMENT_FLAG, hst.INTER_PLACEMENT_FLAG )  AS INTER_PLACEMENT_FLAG
            ,IF(inc.id IS NOT NULL, inc.ARABIC_NAME, hst.ARABIC_NAME )  AS ARABIC_NAME
            ,IF(inc.id IS NOT NULL, inc.ARABIC_ABBR_NAME, hst.ARABIC_ABBR_NAME )  AS ARABIC_ABBR_NAME
            ,IF(inc.id IS NOT NULL, inc.TRADE_SECURITY_NAME, hst.TRADE_SECURITY_NAME )  AS TRADE_SECURITY_NAME
            ,IF(inc.id IS NOT NULL, inc.SHARIAH_FLAG, hst.SHARIAH_FLAG )  AS SHARIAH_FLAG
            ,IF(inc.id IS NOT NULL, inc.OTHER_FLAG, hst.OTHER_FLAG )  AS OTHER_FLAG
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.NIGHT_TRADING_STATUS, hst.NIGHT_TRADING_STATUS )  AS NIGHT_TRADING_STATUS
            ,IF(inc.id IS NOT NULL, inc.ISSUE_PRICE, hst.ISSUE_PRICE )  AS ISSUE_PRICE
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_var_security_basic_info_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_var_security_basic_info_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_var_security_basic_info_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_var_security_basic_info_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()