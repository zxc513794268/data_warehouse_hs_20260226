#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_us_security_success_entrust_di.py
# 程序版本 : V1.00
# Date    : 2025-09-13 08:52:22.911335
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_settle_us_security_success_entrust_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_trd_us_security_success_entrust_di"
    source_table = "sahm_ods.ods_ksa_settle_us_security_success_entrust_di"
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
            COALESCE(c0.currency, money_type) as currency ,
            --case when money_type='1' then 'CNY' when  money_type='2' then 'HKD' when  money_type='4' then 'USD' when money_type='8' then 'SGD' when money_type='16' then 'MYR' when money_type='32' then 'SAR' else money_type end as currency ,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            ASSET_ACCOUNT_ID,
            ACCOUNT_OWNER_ID,
            EXECUTION_REPORT_ID,
            SECURITY_CODE as STOCK_CODE,
            SECURITY_NAME as STOCK_NAME,
            SECURITY_ID as STOCK_ID,
            PRICE,
            QUANTITY,
            AMOUNT,
            ENTRUST_PRICE,
            ENTRUST_QUANTITY,
            ORDER_ID_TO_PARTY,
            ORDER_ID_FROM_PARTY,
            ENTRUST_SIDE,
            ORDER_STATUS,
            CUMULATIVE_QUANTITY,
            TRANSACT_TIME,
            VERIFY_MD5,
            ORDER_ID,
            ENTRUST_ID,
            MONEY_TYPE,
            LEAVES_QUANTITY,
            ACCOUNT_EXECUTIVE,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            ENTRUST_WAY,
            AE_USER_ID,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME,
            UPDATE_TIME,
            SECURITY_TYPE as STOCK_TYPE,
            TRADE_PLATFORM,
            from_unixtime(unix_timestamp(clear_date,'yyyyMMdd'),'yyyy-MM-dd') as clear_date ,
            MONEY_SETTLE_DATE,
            HOLDING_SETTLE_DATE,
            TRADE_VIEW_ID,
            STATUS,
            FROM_SOURCE_NO,
            OPERATOR_ID,
            OPERATOR_NAME,
            LOGIN_ID,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            SUCCESS_BATCH_TITLE,
            US_EXCHANGE,
            EXCHANGE,
            COMPLIANCE_ID,
            PRODUCT_TYPE,
            TRADE_FEE,
            ENTRUST_FEE
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'US_SECURITY_SUCCESS_ENTRUST' AS source_eng_tab_name
            ,from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_settle_us_security_success_entrust_di 
        
        as ods 
        LEFT JOIN currency_config c0 
         ON ods.money_type = c0.money_type_code 
        WHERE ds='{ods_partition}'
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_trd_us_security_success_entrust_di PARTITION (ds)
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.FUND_ACCOUNT, hst.FUND_ACCOUNT )  AS FUND_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_ID, hst.FROM_SOURCE_ID )  AS FROM_SOURCE_ID
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_TYPE, hst.FROM_SOURCE_TYPE )  AS FROM_SOURCE_TYPE
            ,IF(inc.id IS NOT NULL, inc.ASSET_ACCOUNT_ID, hst.ASSET_ACCOUNT_ID )  AS ASSET_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.EXECUTION_REPORT_ID, hst.EXECUTION_REPORT_ID )  AS EXECUTION_REPORT_ID
            ,IF(inc.id IS NOT NULL, inc.STOCK_CODE, hst.STOCK_CODE )  AS STOCK_CODE
            ,IF(inc.id IS NOT NULL, inc.STOCK_NAME, hst.STOCK_NAME )  AS STOCK_NAME
            ,IF(inc.id IS NOT NULL, inc.STOCK_ID, hst.STOCK_ID )  AS STOCK_ID
            ,IF(inc.id IS NOT NULL, inc.PRICE, hst.PRICE )  AS PRICE
            ,IF(inc.id IS NOT NULL, inc.QUANTITY, hst.QUANTITY )  AS QUANTITY
            ,IF(inc.id IS NOT NULL, inc.AMOUNT, hst.AMOUNT )  AS AMOUNT
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_PRICE, hst.ENTRUST_PRICE )  AS ENTRUST_PRICE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_QUANTITY, hst.ENTRUST_QUANTITY )  AS ENTRUST_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.ORDER_ID_TO_PARTY, hst.ORDER_ID_TO_PARTY )  AS ORDER_ID_TO_PARTY
            ,IF(inc.id IS NOT NULL, inc.ORDER_ID_FROM_PARTY, hst.ORDER_ID_FROM_PARTY )  AS ORDER_ID_FROM_PARTY
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_SIDE, hst.ENTRUST_SIDE )  AS ENTRUST_SIDE
            ,IF(inc.id IS NOT NULL, inc.ORDER_STATUS, hst.ORDER_STATUS )  AS ORDER_STATUS
            ,IF(inc.id IS NOT NULL, inc.CUMULATIVE_QUANTITY, hst.CUMULATIVE_QUANTITY )  AS CUMULATIVE_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.TRANSACT_TIME, hst.TRANSACT_TIME )  AS TRANSACT_TIME
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.ORDER_ID, hst.ORDER_ID )  AS ORDER_ID
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_ID, hst.ENTRUST_ID )  AS ENTRUST_ID
            ,IF(inc.id IS NOT NULL, inc.MONEY_TYPE, hst.MONEY_TYPE )  AS MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.LEAVES_QUANTITY, hst.LEAVES_QUANTITY )  AS LEAVES_QUANTITY
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_EXECUTIVE, hst.ACCOUNT_EXECUTIVE )  AS ACCOUNT_EXECUTIVE
            ,IF(inc.id IS NOT NULL, inc.TRADE_DATE, hst.TRADE_DATE )  AS TRADE_DATE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_WAY, hst.ENTRUST_WAY )  AS ENTRUST_WAY
            ,IF(inc.id IS NOT NULL, inc.AE_USER_ID, hst.AE_USER_ID )  AS AE_USER_ID
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME, hst.CREATE_TIME )  AS CREATE_TIME
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME, hst.UPDATE_TIME )  AS UPDATE_TIME
            ,IF(inc.id IS NOT NULL, inc.STOCK_TYPE, hst.STOCK_TYPE )  AS STOCK_TYPE
            ,IF(inc.id IS NOT NULL, inc.TRADE_PLATFORM, hst.TRADE_PLATFORM )  AS TRADE_PLATFORM
            ,IF(inc.id IS NOT NULL, inc.CLEAR_DATE, hst.CLEAR_DATE )  AS CLEAR_DATE
            ,IF(inc.id IS NOT NULL, inc.MONEY_SETTLE_DATE, hst.MONEY_SETTLE_DATE )  AS MONEY_SETTLE_DATE
            ,IF(inc.id IS NOT NULL, inc.HOLDING_SETTLE_DATE, hst.HOLDING_SETTLE_DATE )  AS HOLDING_SETTLE_DATE
            ,IF(inc.id IS NOT NULL, inc.TRADE_VIEW_ID, hst.TRADE_VIEW_ID )  AS TRADE_VIEW_ID
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_NO, hst.FROM_SOURCE_NO )  AS FROM_SOURCE_NO
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_ID, hst.OPERATOR_ID )  AS OPERATOR_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_NAME, hst.OPERATOR_NAME )  AS OPERATOR_NAME
            ,IF(inc.id IS NOT NULL, inc.LOGIN_ID, hst.LOGIN_ID )  AS LOGIN_ID
            ,IF(inc.id IS NOT NULL, inc.BALANCE_LOG_DATE, hst.BALANCE_LOG_DATE )  AS BALANCE_LOG_DATE
            ,IF(inc.id IS NOT NULL, inc.SUCCESS_BATCH_TITLE, hst.SUCCESS_BATCH_TITLE )  AS SUCCESS_BATCH_TITLE
            ,IF(inc.id IS NOT NULL, inc.US_EXCHANGE, hst.US_EXCHANGE )  AS US_EXCHANGE
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE, hst.EXCHANGE )  AS EXCHANGE
            ,IF(inc.id IS NOT NULL, inc.COMPLIANCE_ID, hst.COMPLIANCE_ID )  AS COMPLIANCE_ID
            ,IF(inc.id IS NOT NULL, inc.PRODUCT_TYPE, hst.PRODUCT_TYPE )  AS PRODUCT_TYPE
            ,IF(inc.id IS NOT NULL, inc.TRADE_FEE, hst.TRADE_FEE )  AS TRADE_FEE
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_FEE, hst.ENTRUST_FEE )  AS ENTRUST_FEE
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sas_trd_us_security_success_entrust_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
        ) hst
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