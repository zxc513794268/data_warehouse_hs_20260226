#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_ast_asset_account_transfer_log_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:17:42.384249
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_asset_account_transfer_log_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_ast_asset_account_transfer_log_df"
    source_table = "sahm_ods.ods_ksa_broker_asset_account_transfer_log_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            ID,
            substr(account_owner_id ,2) as client_id,
            base_money_account_id as fund_account,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            ACCOUNT_OWNER_ID,
            ASSET_ACCOUNT_ID,
            TRANSFER_TYPE,
            NEW_ASSET_ACCOUNT_ID,
            OPERATOR_ID,
            TRADE_PLATFORM,
            FROM_SOURCE_ID,
            FROM_SOURCE_TYPE,
            STATUS,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            TRANSFER_BIZ_TYPE,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            PURCHASE_POWER_TYPE,
            MARKET,
            OPERATOR_NAME,
            LOGIN_ID,
            OPERATOR_IP1,
            OPERATOR_IP2,
            OPERATOR_MACHINE_ID,
            OPERATOR_MACHINE_TRACE_ID,
            OPERATOR_MAC_ADDR,
            BASE_MONEY_ACCOUNT_ID,
            NEW_BASE_MONEY_ACCOUNT_ID
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'ASSET_ACCOUNT_TRANSFER_LOG' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_broker_asset_account_transfer_log_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_ast_asset_account_transfer_log_df stored as parquet as
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.FUND_ACCOUNT, hst.FUND_ACCOUNT )  AS FUND_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.ASSET_ACCOUNT_ID, hst.ASSET_ACCOUNT_ID )  AS ASSET_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.TRANSFER_TYPE, hst.TRANSFER_TYPE )  AS TRANSFER_TYPE
            ,IF(inc.id IS NOT NULL, inc.NEW_ASSET_ACCOUNT_ID, hst.NEW_ASSET_ACCOUNT_ID )  AS NEW_ASSET_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_ID, hst.OPERATOR_ID )  AS OPERATOR_ID
            ,IF(inc.id IS NOT NULL, inc.TRADE_PLATFORM, hst.TRADE_PLATFORM )  AS TRADE_PLATFORM
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_ID, hst.FROM_SOURCE_ID )  AS FROM_SOURCE_ID
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_TYPE, hst.FROM_SOURCE_TYPE )  AS FROM_SOURCE_TYPE
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.TRANSFER_BIZ_TYPE, hst.TRANSFER_BIZ_TYPE )  AS TRANSFER_BIZ_TYPE
            ,IF(inc.id IS NOT NULL, inc.TRADE_DATE, hst.TRADE_DATE )  AS TRADE_DATE
            ,IF(inc.id IS NOT NULL, inc.PURCHASE_POWER_TYPE, hst.PURCHASE_POWER_TYPE )  AS PURCHASE_POWER_TYPE
            ,IF(inc.id IS NOT NULL, inc.MARKET, hst.MARKET )  AS MARKET
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_NAME, hst.OPERATOR_NAME )  AS OPERATOR_NAME
            ,IF(inc.id IS NOT NULL, inc.LOGIN_ID, hst.LOGIN_ID )  AS LOGIN_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_IP1, hst.OPERATOR_IP1 )  AS OPERATOR_IP1
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_IP2, hst.OPERATOR_IP2 )  AS OPERATOR_IP2
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_MACHINE_ID, hst.OPERATOR_MACHINE_ID )  AS OPERATOR_MACHINE_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_MACHINE_TRACE_ID, hst.OPERATOR_MACHINE_TRACE_ID )  AS OPERATOR_MACHINE_TRACE_ID
            ,IF(inc.id IS NOT NULL, inc.OPERATOR_MAC_ADDR, hst.OPERATOR_MAC_ADDR )  AS OPERATOR_MAC_ADDR
            ,IF(inc.id IS NOT NULL, inc.BASE_MONEY_ACCOUNT_ID, hst.BASE_MONEY_ACCOUNT_ID )  AS BASE_MONEY_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.NEW_BASE_MONEY_ACCOUNT_ID, hst.NEW_BASE_MONEY_ACCOUNT_ID )  AS NEW_BASE_MONEY_ACCOUNT_ID
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_ast_asset_account_transfer_log_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_ast_asset_account_transfer_log_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_ast_asset_account_transfer_log_df   select * from tmp_sahm_dwd.dwd_sas_ast_asset_account_transfer_log_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()