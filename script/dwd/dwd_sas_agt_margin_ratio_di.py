#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_agt_margin_ratio_di.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:13:10.083794
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_margin_ratio_di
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
    target_table = "sahm_dwd.dwd_sas_agt_margin_ratio_di"
    source_table = "sahm_ods.ods_ksa_broker_margin_ratio_di"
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
            MARKET,
            STOCK_ID,
            STOCK_CODE,
            STOCK_NAME,
            FINANCING_LIMIT,
            MARGIN_RATIO,
            PRICE_CEILING,
            MARGIN_CTRL,
            EFFECTIVE_DATE,
            EXPIRATION_DATE,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            SHORT_MARGIN_RATIO,
            SECURITY_STATUS,
            MONEY_TYPE,
            STATUS,
            MARGIN_SWITCH,
            INIT_MARGIN_RATIO,
            KEEP_MARGIN_RATIO,
            SHORT_SWITCH,
            INIT_SHORT_MARGIN_RATIO,
            KEEP_SHORT_MARGIN_RATIO,
            IB_SHORT_INTEREST_RATE,
            SHORT_REMAINING_QUANTITY,
            ACCOUNT_MARGIN_LIMIT_QUANTITY,
            SHORT_INTEREST_DAYS,
            SHORT_INTEREST_TYPE,
            SETTLE_MARGIN_RATIO,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            OPERATOR_ID,
            OPERATOR_NAME,
            LOGIN_ID,
            OPERATION_TIME,
            SHORT_INTEREST_RATE,
            NOTES,
            MODE_TYPE,
            PURCHASE_FORMULA_TYPE,
            VCS_SHORT_INTEREST_RATE,
            VCS_SHORT_REMAINING_QUANTITY,
            VT_SHORT_INTEREST_RATE,
            VT_SHORT_REMAINING_QUANTITY,
            IB_SHORT_REMAINING_QUANTITY
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'MARGIN_RATIO' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_broker_margin_ratio_di 
              
         as ods 
 LEFT JOIN currency_config c0 
 ON ods.money_type = c0.money_type_code 
WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_agt_margin_ratio_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.MARKET, hst.MARKET )  AS MARKET
            ,IF(inc.id IS NOT NULL, inc.STOCK_ID, hst.STOCK_ID )  AS STOCK_ID
            ,IF(inc.id IS NOT NULL, inc.STOCK_CODE, hst.STOCK_CODE )  AS STOCK_CODE
            ,IF(inc.id IS NOT NULL, inc.STOCK_NAME, hst.STOCK_NAME )  AS STOCK_NAME
            ,IF(inc.id IS NOT NULL, inc.FINANCING_LIMIT, hst.FINANCING_LIMIT )  AS FINANCING_LIMIT
            ,IF(inc.id IS NOT NULL, inc.MARGIN_RATIO, hst.MARGIN_RATIO )  AS MARGIN_RATIO
            ,IF(inc.id IS NOT NULL, inc.PRICE_CEILING, hst.PRICE_CEILING )  AS PRICE_CEILING
            ,IF(inc.id IS NOT NULL, inc.MARGIN_CTRL, hst.MARGIN_CTRL )  AS MARGIN_CTRL
            ,IF(inc.id IS NOT NULL, inc.EFFECTIVE_DATE, hst.EFFECTIVE_DATE )  AS EFFECTIVE_DATE
            ,IF(inc.id IS NOT NULL, inc.EXPIRATION_DATE, hst.EXPIRATION_DATE )  AS EXPIRATION_DATE
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.SHORT_MARGIN_RATIO, hst.SHORT_MARGIN_RATIO )  AS SHORT_MARGIN_RATIO
            ,IF(inc.id IS NOT NULL, inc.SECURITY_STATUS, hst.SECURITY_STATUS )  AS SECURITY_STATUS
            ,IF(inc.id IS NOT NULL, inc.MONEY_TYPE, hst.MONEY_TYPE )  AS MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.MARGIN_SWITCH, hst.MARGIN_SWITCH )  AS MARGIN_SWITCH
            ,IF(inc.id IS NOT NULL, inc.INIT_MARGIN_RATIO, hst.INIT_MARGIN_RATIO )  AS INIT_MARGIN_RATIO
            ,IF(inc.id IS NOT NULL, inc.KEEP_MARGIN_RATIO, hst.KEEP_MARGIN_RATIO )  AS KEEP_MARGIN_RATIO
            ,IF(inc.id IS NOT NULL, inc.SHORT_SWITCH, hst.SHORT_SWITCH )  AS SHORT_SWITCH
            ,IF(inc.id IS NOT NULL, inc.INIT_SHORT_MARGIN_RATIO, hst.INIT_SHORT_MARGIN_RATIO )  AS INIT_SHORT_MARGIN_RATIO
            ,IF(inc.id IS NOT NULL, inc.KEEP_SHORT_MARGIN_RATIO, hst.KEEP_SHORT_MARGIN_RATIO )  AS KEEP_SHORT_MARGIN_RATIO
            ,IF(inc.id IS NOT NULL, inc.IB_SHORT_INTEREST_RATE, hst.IB_SHORT_INTEREST_RATE )  AS IB_SHORT_INTEREST_RATE
            ,IF(inc.id IS NOT NULL, inc.SHORT_REMAINING_QUANTITY, hst.SHORT_REMAINING_QUANTITY )  AS SHORT_REMAINING_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_MARGIN_LIMIT_QUANTITY, hst.ACCOUNT_MARGIN_LIMIT_QUANTITY )  AS ACCOUNT_MARGIN_LIMIT_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.SHORT_INTEREST_DAYS, hst.SHORT_INTEREST_DAYS )  AS SHORT_INTEREST_DAYS
            ,IF(inc.id IS NOT NULL, inc.SHORT_INTEREST_TYPE, hst.SHORT_INTEREST_TYPE )  AS SHORT_INTEREST_TYPE
            ,IF(inc.id IS NOT NULL, inc.SETTLE_MARGIN_RATIO, hst.SETTLE_MARGIN_RATIO )  AS SETTLE_MARGIN_RATIO
            ,IF(inc.id IS NOT NULL, inc.BALANCE_LOG_DATE, hst.BALANCE_LOG_DATE )  AS BALANCE_LOG_DATE
            ,IF(inc.id IS NOT NULL, inc.TRADE_DATE, hst.TRADE_DATE )  AS TRADE_DATE
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_ID, hst.OPERATOR_ID )  AS OPERATOR_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_NAME, hst.OPERATOR_NAME )  AS OPERATOR_NAME
            ,IF(inc.id IS NOT NULL, inc.LOGIN_ID, hst.LOGIN_ID )  AS LOGIN_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATION_TIME, hst.OPERATION_TIME )  AS OPERATION_TIME
            ,IF(inc.id IS NOT NULL, inc.SHORT_INTEREST_RATE, hst.SHORT_INTEREST_RATE )  AS SHORT_INTEREST_RATE
            ,IF(inc.id IS NOT NULL, inc.NOTES, hst.NOTES )  AS NOTES
            ,IF(inc.id IS NOT NULL, inc.MODE_TYPE, hst.MODE_TYPE )  AS MODE_TYPE
            ,IF(inc.id IS NOT NULL, inc.PURCHASE_FORMULA_TYPE, hst.PURCHASE_FORMULA_TYPE )  AS PURCHASE_FORMULA_TYPE
            ,IF(inc.id IS NOT NULL, inc.VCS_SHORT_INTEREST_RATE, hst.VCS_SHORT_INTEREST_RATE )  AS VCS_SHORT_INTEREST_RATE
            ,IF(inc.id IS NOT NULL, inc.VCS_SHORT_REMAINING_QUANTITY, hst.VCS_SHORT_REMAINING_QUANTITY )  AS VCS_SHORT_REMAINING_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.VT_SHORT_INTEREST_RATE, hst.VT_SHORT_INTEREST_RATE )  AS VT_SHORT_INTEREST_RATE
            ,IF(inc.id IS NOT NULL, inc.VT_SHORT_REMAINING_QUANTITY, hst.VT_SHORT_REMAINING_QUANTITY )  AS VT_SHORT_REMAINING_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.IB_SHORT_REMAINING_QUANTITY, hst.IB_SHORT_REMAINING_QUANTITY )  AS IB_SHORT_REMAINING_QUANTITY
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_agt_margin_ratio_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_agt_margin_ratio_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_agt_margin_ratio_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_agt_margin_ratio_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()