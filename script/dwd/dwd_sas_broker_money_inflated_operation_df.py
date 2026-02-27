#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_broker_money_inflated_operation_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:13:44.918572
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_money_inflated_operation_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_broker_money_inflated_operation_df"
    source_table = "sahm_ods.ods_ksa_broker_money_inflated_operation_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()

    # 创建币种配置表视图
    currency_config_sql = """
    SELECT entry_value as money_type_code, entry_key as currency
    FROM sahm_dwd.dwd_sa_pub_sys_dict_entry_df
    WHERE entry_catalog_code = 11002 AND active = 1
    """
    spark.sql(currency_config_sql).createOrReplaceTempView("currency_config")
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            ID,
            substr(account_owner_id ,2) as client_id,
            base_money_account_id as fund_account,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            COALESCE(c0.currency, money_type) as currency ,
            ACCOUNT_OWNER_ID,
            BASE_MONEY_ACCOUNT_ID,
            MONEY_TYPE,
            AMOUNT,
            MARKET,
            from_unixtime(unix_timestamp(balance_log_date,'yyyyMMdd'),'yyyy-MM-dd') as balance_log_date ,
            EFFECTIVE_DATE,
            from_unixtime(unix_timestamp(trade_date,'yyyyMMdd'),'yyyy-MM-dd') as trade_date ,
            BACK_DATE,
            USER_ID,
            USER_NAME,
            LOGIN_ID,
            NEED_ADD,
            OUR_ACCOUNT_SHORT_CODE,
            OUR_ACCOUNT_CODE_FROM_BANK,
            REMARK,
            TRANSFER_BIZ_TYPE,
            BIZ_DESC,
            BIZ_CODE,
            OTHER_TRANSFER_BIZ_TYPE,
            OTHER_BIZ_DESC,
            OTHER_BIZ_CODE,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            STATUS
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'MONEY_INFLATED_OPERATION' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_broker_money_inflated_operation_di 
              
         as ods 
 LEFT JOIN currency_config c0 
 ON ods.money_type = c0.money_type_code 
WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_broker_money_inflated_operation_df stored as parquet as
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.FUND_ACCOUNT, hst.FUND_ACCOUNT )  AS FUND_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.CURRENCY, hst.CURRENCY )  AS CURRENCY
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.BASE_MONEY_ACCOUNT_ID, hst.BASE_MONEY_ACCOUNT_ID )  AS BASE_MONEY_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.MONEY_TYPE, hst.MONEY_TYPE )  AS MONEY_TYPE
            ,IF(inc.id IS NOT NULL, inc.AMOUNT, hst.AMOUNT )  AS AMOUNT
            ,IF(inc.id IS NOT NULL, inc.MARKET, hst.MARKET )  AS MARKET
            ,IF(inc.id IS NOT NULL, inc.BALANCE_LOG_DATE, hst.BALANCE_LOG_DATE )  AS BALANCE_LOG_DATE
            ,IF(inc.id IS NOT NULL, inc.EFFECTIVE_DATE, hst.EFFECTIVE_DATE )  AS EFFECTIVE_DATE
            ,IF(inc.id IS NOT NULL, inc.TRADE_DATE, hst.TRADE_DATE )  AS TRADE_DATE
            ,IF(inc.id IS NOT NULL, inc.BACK_DATE, hst.BACK_DATE )  AS BACK_DATE
            ,IF(inc.id IS NOT NULL, inc.USER_ID, hst.USER_ID )  AS USER_ID
            ,IF(inc.id IS NOT NULL, inc.USER_NAME, hst.USER_NAME )  AS USER_NAME
            ,IF(inc.id IS NOT NULL, inc.LOGIN_ID, hst.LOGIN_ID )  AS LOGIN_ID
            ,IF(inc.id IS NOT NULL, inc.NEED_ADD, hst.NEED_ADD )  AS NEED_ADD
            ,IF(inc.id IS NOT NULL, inc.OUR_ACCOUNT_SHORT_CODE, hst.OUR_ACCOUNT_SHORT_CODE )  AS OUR_ACCOUNT_SHORT_CODE
            ,IF(inc.id IS NOT NULL, inc.OUR_ACCOUNT_CODE_FROM_BANK, hst.OUR_ACCOUNT_CODE_FROM_BANK )  AS OUR_ACCOUNT_CODE_FROM_BANK
            ,IF(inc.id IS NOT NULL, inc.REMARK, hst.REMARK )  AS REMARK
            ,IF(inc.id IS NOT NULL, inc.TRANSFER_BIZ_TYPE, hst.TRANSFER_BIZ_TYPE )  AS TRANSFER_BIZ_TYPE
            ,IF(inc.id IS NOT NULL, inc.BIZ_DESC, hst.BIZ_DESC )  AS BIZ_DESC
            ,IF(inc.id IS NOT NULL, inc.BIZ_CODE, hst.BIZ_CODE )  AS BIZ_CODE
            ,IF(inc.id IS NOT NULL, inc.OTHER_TRANSFER_BIZ_TYPE, hst.OTHER_TRANSFER_BIZ_TYPE )  AS OTHER_TRANSFER_BIZ_TYPE
            ,IF(inc.id IS NOT NULL, inc.OTHER_BIZ_DESC, hst.OTHER_BIZ_DESC )  AS OTHER_BIZ_DESC
            ,IF(inc.id IS NOT NULL, inc.OTHER_BIZ_CODE, hst.OTHER_BIZ_CODE )  AS OTHER_BIZ_CODE
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_broker_money_inflated_operation_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_broker_money_inflated_operation_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_broker_money_inflated_operation_df   select * from tmp_sahm_dwd.dwd_sas_broker_money_inflated_operation_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()