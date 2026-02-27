#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_ast_customer_equity_di.py
# 程序版本 : V1.00
# Date    : 2023-12-19 12:12:52.285327
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_settle_customer_equity_di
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
    target_table = "sahm_dwd.dwd_sas_ast_customer_equity_di"
    source_table = "sahm_ods.ods_ksa_settle_customer_equity_di"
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
            COALESCE(c1.currency, fee_type) as fee_currency,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            COALESCE(c0.currency, dividend_money_type) as dividend_currency ,
            CORP_EQUITY_ID,
            MARKET_TYPE,
            TRAILER_NUMBER,
            ACCOUNT_OWNER_ID,
            ACCOUNT_ASSET_ID,
            ACCOUNT_OWNER_NAME,
            HOSTING_PROVIDER,
            SUB_POSITION,
            STATUS,
            SECURITY_ID as STOCK_ID,
            SECURITY_NAME as STOCK_NAME,
            SECURITY_CODE as STOCK_CODE,
            EQUITY_TYPE,
            SETTLE_DATE,
            EXPIRED_DATE,
            REGISTER_DATE,
            BOOK_CLOSE_DATE,
            END_BOOK_CLOSE_DATE,
            REGISTER_SHARE,
            STREET_SHARE,
            NOMINEE_SHARE,
            DIVIDEND_SHARE,
            DIVIDEND_SHARE_MARKET,
            DIVIDEND_SECURITY_CODE,
            DIVIDEND_MONEY,
            DIVIDEND_MONEY_TYPE,
            TRANSFER_FEE,
            HANDLING_FEE,
            OTHER_FEE,
            FEE_TYPE,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            FLAG_BIT,
            PAYMENT_DATE,
            STREET_NEW_SHARE,
            NOMINEE_NEW_SHARE,
            PICK_MONEY_PRICE,
            ZERO_MONEY_TYPE,
            ZERO_DIVIDEND_MONEY,
            DIVIDEND_PER_SHARE,
            SUB_EQUITY_TYPE,
            DIVIDEND_SECURITY_ID,
            EQUITY_PLAN_ID,
            US_FEE,
            STREET_YET_BACK_SHARE,
            NOMINEE_YET_BACK_SHARE,
            ZERO_DIVIDEND_SHARE,
            DIV_SECURITY_NAME,
            BONUS_STREET,
            BONUS_NOMINEE,
            STREET_REAL,
            BRANCH_ID,
            CUSTODIAN_ID,
            FARE1,
            FARE2,
            FARE3,
            SHOW_BIT,
            ACCOUNT_CATEGORY,
            COLLECTION_FEE,
            OWN_SHARE,
            BONUS_OWN,
            OPERATOR_ID,
            OPERATOR_NAME,
            LOGIN_ID,
            MODIFY_DATE,
            TRADE_REG_DATE,
            TRADE_EXPIRED_DATE,
            ACCEPT_SHARE,
            FREEZE_STATE,
            FREEZE_NUM,
            FREEZE_DATE,
            NAME_CLS_SHARE,
            SELECT_DIV_QTY,
            SELECT_BONUS_QTY,
            ENCRYPTED,
            HS_DATA_FLAG,
            SHORT_FREEZE_AMOUNT,
            WITHHOLDING_TAX
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'CUSTOMER_EQUITY' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_settle_customer_equity_di 
              
         as ods 
 LEFT JOIN currency_config c0 
 ON ods.dividend_money_type = c0.money_type_code 

 LEFT JOIN currency_config c1 
 ON ods.fee_type = c1.money_type_code 
WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_ast_customer_equity_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.fee_currency, hst.fee_currency )  AS fee_currency
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.dividend_currency, hst.dividend_currency )  AS dividend_currency
            ,IF(inc.id IS NOT NULL, inc.CORP_EQUITY_ID, hst.CORP_EQUITY_ID )  AS CORP_EQUITY_ID
            ,IF(inc.id IS NOT NULL, inc.MARKET_TYPE, hst.MARKET_TYPE )  AS MARKET_TYPE
            ,IF(inc.id IS NOT NULL, inc.TRAILER_NUMBER, hst.TRAILER_NUMBER )  AS TRAILER_NUMBER
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_ASSET_ID, hst.ACCOUNT_ASSET_ID )  AS ACCOUNT_ASSET_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_NAME, hst.ACCOUNT_OWNER_NAME )  AS ACCOUNT_OWNER_NAME
            ,IF(inc.id IS NOT NULL, inc.HOSTING_PROVIDER, hst.HOSTING_PROVIDER )  AS HOSTING_PROVIDER
            ,IF(inc.id IS NOT NULL, inc.SUB_POSITION, hst.SUB_POSITION )  AS SUB_POSITION
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.STOCK_ID, hst.STOCK_ID )  AS STOCK_ID
            ,IF(inc.id IS NOT NULL, inc.STOCK_NAME, hst.STOCK_NAME )  AS STOCK_NAME
            ,IF(inc.id IS NOT NULL, inc.STOCK_CODE, hst.STOCK_CODE )  AS STOCK_CODE
            ,IF(inc.id IS NOT NULL, inc.EQUITY_TYPE, hst.EQUITY_TYPE )  AS EQUITY_TYPE
            ,IF(inc.id IS NOT NULL, inc.SETTLE_DATE, hst.SETTLE_DATE )  AS SETTLE_DATE
            ,IF(inc.id IS NOT NULL, inc.EXPIRED_DATE, hst.EXPIRED_DATE )  AS EXPIRED_DATE
            ,IF(inc.id IS NOT NULL, inc.REGISTER_DATE, hst.REGISTER_DATE )  AS REGISTER_DATE
            ,IF(inc.id IS NOT NULL, inc.BOOK_CLOSE_DATE, hst.BOOK_CLOSE_DATE )  AS BOOK_CLOSE_DATE
            ,IF(inc.id IS NOT NULL, inc.END_BOOK_CLOSE_DATE, hst.END_BOOK_CLOSE_DATE )  AS END_BOOK_CLOSE_DATE
            ,IF(inc.id IS NOT NULL, inc.REGISTER_SHARE, hst.REGISTER_SHARE )  AS REGISTER_SHARE
            ,IF(inc.id IS NOT NULL, inc.STREET_SHARE, hst.STREET_SHARE )  AS STREET_SHARE
            ,IF(inc.id IS NOT NULL, inc.NOMINEE_SHARE, hst.NOMINEE_SHARE )  AS NOMINEE_SHARE
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_SHARE, hst.DIVIDEND_SHARE )  AS DIVIDEND_SHARE
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_SHARE_MARKET, hst.DIVIDEND_SHARE_MARKET )  AS DIVIDEND_SHARE_MARKET
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_SECURITY_CODE, hst.DIVIDEND_SECURITY_CODE )  AS DIVIDEND_SECURITY_CODE
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_MONEY, hst.DIVIDEND_MONEY )  AS DIVIDEND_MONEY
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_MONEY_TYPE, hst.DIVIDEND_MONEY_TYPE )  AS DIVIDEND_MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.TRANSFER_FEE, hst.TRANSFER_FEE )  AS TRANSFER_FEE
            ,IF(inc.id IS NOT NULL, inc.HANDLING_FEE, hst.HANDLING_FEE )  AS HANDLING_FEE
            ,IF(inc.id IS NOT NULL, inc.OTHER_FEE, hst.OTHER_FEE )  AS OTHER_FEE
            ,IF(inc.id IS NOT NULL, inc.FEE_TYPE, hst.FEE_TYPE )  AS FEE_TYPE
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.PAYMENT_DATE, hst.PAYMENT_DATE )  AS PAYMENT_DATE
            ,IF(inc.id IS NOT NULL, inc.STREET_NEW_SHARE, hst.STREET_NEW_SHARE )  AS STREET_NEW_SHARE
            ,IF(inc.id IS NOT NULL, inc.NOMINEE_NEW_SHARE, hst.NOMINEE_NEW_SHARE )  AS NOMINEE_NEW_SHARE
            ,IF(inc.id IS NOT NULL, inc.PICK_MONEY_PRICE, hst.PICK_MONEY_PRICE )  AS PICK_MONEY_PRICE
            ,IF(inc.id IS NOT NULL, inc.ZERO_MONEY_TYPE, hst.ZERO_MONEY_TYPE )  AS ZERO_MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.ZERO_DIVIDEND_MONEY, hst.ZERO_DIVIDEND_MONEY )  AS ZERO_DIVIDEND_MONEY
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_PER_SHARE, hst.DIVIDEND_PER_SHARE )  AS DIVIDEND_PER_SHARE
            ,IF(inc.id IS NOT NULL, inc.SUB_EQUITY_TYPE, hst.SUB_EQUITY_TYPE )  AS SUB_EQUITY_TYPE
            ,IF(inc.id IS NOT NULL, inc.DIVIDEND_SECURITY_ID, hst.DIVIDEND_SECURITY_ID )  AS DIVIDEND_SECURITY_ID
            ,IF(inc.id IS NOT NULL, inc.EQUITY_PLAN_ID, hst.EQUITY_PLAN_ID )  AS EQUITY_PLAN_ID
            ,IF(inc.id IS NOT NULL, inc.US_FEE, hst.US_FEE )  AS US_FEE
            ,IF(inc.id IS NOT NULL, inc.STREET_YET_BACK_SHARE, hst.STREET_YET_BACK_SHARE )  AS STREET_YET_BACK_SHARE
            ,IF(inc.id IS NOT NULL, inc.NOMINEE_YET_BACK_SHARE, hst.NOMINEE_YET_BACK_SHARE )  AS NOMINEE_YET_BACK_SHARE
            ,IF(inc.id IS NOT NULL, inc.ZERO_DIVIDEND_SHARE, hst.ZERO_DIVIDEND_SHARE )  AS ZERO_DIVIDEND_SHARE
            ,IF(inc.id IS NOT NULL, inc.DIV_SECURITY_NAME, hst.DIV_SECURITY_NAME )  AS DIV_SECURITY_NAME
            ,IF(inc.id IS NOT NULL, inc.BONUS_STREET, hst.BONUS_STREET )  AS BONUS_STREET
            ,IF(inc.id IS NOT NULL, inc.BONUS_NOMINEE, hst.BONUS_NOMINEE )  AS BONUS_NOMINEE
            ,IF(inc.id IS NOT NULL, inc.STREET_REAL, hst.STREET_REAL )  AS STREET_REAL
            ,IF(inc.id IS NOT NULL, inc.BRANCH_ID, hst.BRANCH_ID )  AS BRANCH_ID
            ,IF(inc.id IS NOT NULL, inc.CUSTODIAN_ID, hst.CUSTODIAN_ID )  AS CUSTODIAN_ID
            ,IF(inc.id IS NOT NULL, inc.FARE1, hst.FARE1 )  AS FARE1
            ,IF(inc.id IS NOT NULL, inc.FARE2, hst.FARE2 )  AS FARE2
            ,IF(inc.id IS NOT NULL, inc.FARE3, hst.FARE3 )  AS FARE3
            ,IF(inc.id IS NOT NULL, inc.SHOW_BIT, hst.SHOW_BIT )  AS SHOW_BIT
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_CATEGORY, hst.ACCOUNT_CATEGORY )  AS ACCOUNT_CATEGORY
            ,IF(inc.id IS NOT NULL, inc.COLLECTION_FEE, hst.COLLECTION_FEE )  AS COLLECTION_FEE
            ,IF(inc.id IS NOT NULL, inc.OWN_SHARE, hst.OWN_SHARE )  AS OWN_SHARE
            ,IF(inc.id IS NOT NULL, inc.BONUS_OWN, hst.BONUS_OWN )  AS BONUS_OWN
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_ID, hst.OPERATOR_ID )  AS OPERATOR_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_NAME, hst.OPERATOR_NAME )  AS OPERATOR_NAME
            ,IF(inc.id IS NOT NULL, inc.LOGIN_ID, hst.LOGIN_ID )  AS LOGIN_ID
            ,IF(inc.id IS NOT NULL, inc.MODIFY_DATE, hst.MODIFY_DATE )  AS MODIFY_DATE
            ,IF(inc.id IS NOT NULL, inc.TRADE_REG_DATE, hst.TRADE_REG_DATE )  AS TRADE_REG_DATE
            ,IF(inc.id IS NOT NULL, inc.TRADE_EXPIRED_DATE, hst.TRADE_EXPIRED_DATE )  AS TRADE_EXPIRED_DATE
            ,IF(inc.id IS NOT NULL, inc.ACCEPT_SHARE, hst.ACCEPT_SHARE )  AS ACCEPT_SHARE
            ,IF(inc.id IS NOT NULL, inc.FREEZE_STATE, hst.FREEZE_STATE )  AS FREEZE_STATE
            ,IF(inc.id IS NOT NULL, inc.FREEZE_NUM, hst.FREEZE_NUM )  AS FREEZE_NUM
            ,IF(inc.id IS NOT NULL, inc.FREEZE_DATE, hst.FREEZE_DATE )  AS FREEZE_DATE
            ,IF(inc.id IS NOT NULL, inc.NAME_CLS_SHARE, hst.NAME_CLS_SHARE )  AS NAME_CLS_SHARE
            ,IF(inc.id IS NOT NULL, inc.SELECT_DIV_QTY, hst.SELECT_DIV_QTY )  AS SELECT_DIV_QTY
            ,IF(inc.id IS NOT NULL, inc.SELECT_BONUS_QTY, hst.SELECT_BONUS_QTY )  AS SELECT_BONUS_QTY
            ,IF(inc.id IS NOT NULL, inc.ENCRYPTED, hst.ENCRYPTED )  AS ENCRYPTED
            ,IF(inc.id IS NOT NULL, inc.HS_DATA_FLAG, hst.HS_DATA_FLAG )  AS HS_DATA_FLAG
            ,IF(inc.id IS NOT NULL, inc.SHORT_FREEZE_AMOUNT, hst.SHORT_FREEZE_AMOUNT )  AS SHORT_FREEZE_AMOUNT
            ,IF(inc.id IS NOT NULL, inc.WITHHOLDING_TAX, hst.WITHHOLDING_TAX )  AS WITHHOLDING_TAX
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_ast_customer_equity_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_ast_customer_equity_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_ast_customer_equity_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_ast_customer_equity_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()