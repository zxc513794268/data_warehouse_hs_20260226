#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_acc_asset_account_df.py
# 程序版本 : V1.00
# Date    : 2023-12-19 12:10:31.820252
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_asset_account_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_acc_asset_account_df"
    source_table = "sahm_ods.ods_ksa_broker_asset_account_di"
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
            BRANCH_CODE,
            ACCOUNT_CATEGORY,
            MAIN_FLAG,
            ORG_FLAG,
            ACCOUNT_LEVEL,
            EFFECT_DATE,
            OWNER_RIGHT_FLAG,
            OWNER_LIMIT_FLAG,
            PROFIT_FLAG,
            ENTRUST_WAY,
            OPEN_DATE,
            CLOSE_DATE,
            STATEMENT_FLAG,
            OPEN_BUSINESS_FLAG,
            MARKET,
            ACCOUNT_STATUS,
            INTERNAL_REMARK,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            LOCK_CHANGE_TIME,
            FORCE_UNLOCKED_VERSION,
            TRADE_LOCKED,
            FROM_OWNER_SOURCE_ID,
            COMMISSION_FEE_PLAN_ID,
            WITHHOLDING_FEE_PLAN_ID,
            SERVICE_FEE_PLAN_ID,
            ORDER_IN_MONTH,
            FIRST_FORM_TIME,
            NEW_ASSET_ACCOUNT_ID,
            PURCHASE_POWER_TYPE,
            FIRST_SETTLE_TIME,
            ACCOUNT_MARKED_FLAG,
            STATEMENT_CATEGORY,
            DVP_AMOUNT,
            BASE_MONEY_ACCOUNT_ID,
            FEE_LEVEL_BIT,
            CREDIT_LIMIT,
            MARGIN_LIMIT,
            CREDIT_LIMIT_EXPIRY_DATE,
            MARGIN_LIMIT_EXPIRY_DATE,
            EXCHANGE_CSD_ACCOUNT,
            EXCHANGE_SECURITY_ACCOUNT,
            EXCHANGE_INVERSTOR_ID
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'ASSET_ACCOUNT' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_broker_asset_account_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_acc_asset_account_df stored as parquet as
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.FUND_ACCOUNT, hst.FUND_ACCOUNT )  AS FUND_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.BRANCH_CODE, hst.BRANCH_CODE )  AS BRANCH_CODE
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_CATEGORY, hst.ACCOUNT_CATEGORY )  AS ACCOUNT_CATEGORY
            ,IF(inc.id IS NOT NULL, inc.MAIN_FLAG, hst.MAIN_FLAG )  AS MAIN_FLAG
            ,IF(inc.id IS NOT NULL, inc.ORG_FLAG, hst.ORG_FLAG )  AS ORG_FLAG
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_LEVEL, hst.ACCOUNT_LEVEL )  AS ACCOUNT_LEVEL
            ,IF(inc.id IS NOT NULL, inc.EFFECT_DATE, hst.EFFECT_DATE )  AS EFFECT_DATE
            ,IF(inc.id IS NOT NULL, inc.OWNER_RIGHT_FLAG, hst.OWNER_RIGHT_FLAG )  AS OWNER_RIGHT_FLAG
            ,IF(inc.id IS NOT NULL, inc.OWNER_LIMIT_FLAG, hst.OWNER_LIMIT_FLAG )  AS OWNER_LIMIT_FLAG
            ,IF(inc.id IS NOT NULL, inc.PROFIT_FLAG, hst.PROFIT_FLAG )  AS PROFIT_FLAG
            ,IF(inc.id IS NOT NULL, inc.ENTRUST_WAY, hst.ENTRUST_WAY )  AS ENTRUST_WAY
            ,IF(inc.id IS NOT NULL, inc.OPEN_DATE, hst.OPEN_DATE )  AS OPEN_DATE
            ,IF(inc.id IS NOT NULL, inc.CLOSE_DATE, hst.CLOSE_DATE )  AS CLOSE_DATE
            ,IF(inc.id IS NOT NULL, inc.STATEMENT_FLAG, hst.STATEMENT_FLAG )  AS STATEMENT_FLAG
            ,IF(inc.id IS NOT NULL, inc.OPEN_BUSINESS_FLAG, hst.OPEN_BUSINESS_FLAG )  AS OPEN_BUSINESS_FLAG
            ,IF(inc.id IS NOT NULL, inc.MARKET, hst.MARKET )  AS MARKET
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_STATUS, hst.ACCOUNT_STATUS )  AS ACCOUNT_STATUS
            ,IF(inc.id IS NOT NULL, inc.INTERNAL_REMARK, hst.INTERNAL_REMARK )  AS INTERNAL_REMARK
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.LOCK_CHANGE_TIME, hst.LOCK_CHANGE_TIME )  AS LOCK_CHANGE_TIME
            ,IF(inc.id IS NOT NULL, inc.FORCE_UNLOCKED_VERSION, hst.FORCE_UNLOCKED_VERSION )  AS FORCE_UNLOCKED_VERSION
            ,IF(inc.id IS NOT NULL, inc.TRADE_LOCKED, hst.TRADE_LOCKED )  AS TRADE_LOCKED
            ,IF(inc.id IS NOT NULL, inc.FROM_OWNER_SOURCE_ID, hst.FROM_OWNER_SOURCE_ID )  AS FROM_OWNER_SOURCE_ID
            ,IF(inc.id IS NOT NULL, inc.COMMISSION_FEE_PLAN_ID, hst.COMMISSION_FEE_PLAN_ID )  AS COMMISSION_FEE_PLAN_ID
            ,IF(inc.id IS NOT NULL, inc.WITHHOLDING_FEE_PLAN_ID, hst.WITHHOLDING_FEE_PLAN_ID )  AS WITHHOLDING_FEE_PLAN_ID
            ,IF(inc.id IS NOT NULL, inc.SERVICE_FEE_PLAN_ID, hst.SERVICE_FEE_PLAN_ID )  AS SERVICE_FEE_PLAN_ID
            ,IF(inc.id IS NOT NULL, inc.ORDER_IN_MONTH, hst.ORDER_IN_MONTH )  AS ORDER_IN_MONTH
            ,IF(inc.id IS NOT NULL, inc.FIRST_FORM_TIME, hst.FIRST_FORM_TIME )  AS FIRST_FORM_TIME
            ,IF(inc.id IS NOT NULL, inc.NEW_ASSET_ACCOUNT_ID, hst.NEW_ASSET_ACCOUNT_ID )  AS NEW_ASSET_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.PURCHASE_POWER_TYPE, hst.PURCHASE_POWER_TYPE )  AS PURCHASE_POWER_TYPE
            ,IF(inc.id IS NOT NULL, inc.FIRST_SETTLE_TIME, hst.FIRST_SETTLE_TIME )  AS FIRST_SETTLE_TIME
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_MARKED_FLAG, hst.ACCOUNT_MARKED_FLAG )  AS ACCOUNT_MARKED_FLAG
            ,IF(inc.id IS NOT NULL, inc.STATEMENT_CATEGORY, hst.STATEMENT_CATEGORY )  AS STATEMENT_CATEGORY
            ,IF(inc.id IS NOT NULL, inc.DVP_AMOUNT, hst.DVP_AMOUNT )  AS DVP_AMOUNT
            ,IF(inc.id IS NOT NULL, inc.BASE_MONEY_ACCOUNT_ID, hst.BASE_MONEY_ACCOUNT_ID )  AS BASE_MONEY_ACCOUNT_ID
            ,IF(inc.id IS NOT NULL, inc.FEE_LEVEL_BIT, hst.FEE_LEVEL_BIT )  AS FEE_LEVEL_BIT
            ,IF(inc.id IS NOT NULL, inc.CREDIT_LIMIT, hst.CREDIT_LIMIT )  AS CREDIT_LIMIT
            ,IF(inc.id IS NOT NULL, inc.MARGIN_LIMIT, hst.MARGIN_LIMIT )  AS MARGIN_LIMIT
            ,IF(inc.id IS NOT NULL, inc.CREDIT_LIMIT_EXPIRY_DATE, hst.CREDIT_LIMIT_EXPIRY_DATE )  AS CREDIT_LIMIT_EXPIRY_DATE
            ,IF(inc.id IS NOT NULL, inc.MARGIN_LIMIT_EXPIRY_DATE, hst.MARGIN_LIMIT_EXPIRY_DATE )  AS MARGIN_LIMIT_EXPIRY_DATE
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_CSD_ACCOUNT, hst.EXCHANGE_CSD_ACCOUNT )  AS EXCHANGE_CSD_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_SECURITY_ACCOUNT, hst.EXCHANGE_SECURITY_ACCOUNT )  AS EXCHANGE_SECURITY_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_INVERSTOR_ID, hst.EXCHANGE_INVERSTOR_ID )  AS EXCHANGE_INVERSTOR_ID
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_acc_asset_account_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_acc_asset_account_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_acc_asset_account_df   select * from tmp_sahm_dwd.dwd_sas_acc_asset_account_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()