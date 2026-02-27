#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_pty_fix_account_df.py
# 程序版本 : V1.00
# Date    : 2023-12-19 12:13:31.959850
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_fix_account_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_pty_fix_account_df"
    source_table = "sahm_ods.ods_ksa_broker_fix_account_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            ID,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            MARKET,
            ACCOUNT_NUMBER,
            ACCOUNT_NAME,
            USER_NAME,
            NATIONALITY,
            SIDE,
            OPTION_CALL_SIDE,
            OPTION_PUT_SIDE,
            CUSTODIAN_ID,
            CUSTODIAN_NAME,
            BRANCH_ID,
            BRANCH_NAME,
            STATUS,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            VERIFY_MD5,
            ACCOUNT_CATEGORY,
            WHT_RATE
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'FIX_ACCOUNT' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_broker_fix_account_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_pty_fix_account_df stored as parquet as
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.MARKET, hst.MARKET )  AS MARKET
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_NUMBER, hst.ACCOUNT_NUMBER )  AS ACCOUNT_NUMBER
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_NAME, hst.ACCOUNT_NAME )  AS ACCOUNT_NAME
            ,IF(inc.id IS NOT NULL, inc.USER_NAME, hst.USER_NAME )  AS USER_NAME
            ,IF(inc.id IS NOT NULL, inc.NATIONALITY, hst.NATIONALITY )  AS NATIONALITY
            ,IF(inc.id IS NOT NULL, inc.SIDE, hst.SIDE )  AS SIDE
            ,IF(inc.id IS NOT NULL, inc.OPTION_CALL_SIDE, hst.OPTION_CALL_SIDE )  AS OPTION_CALL_SIDE
            ,IF(inc.id IS NOT NULL, inc.OPTION_PUT_SIDE, hst.OPTION_PUT_SIDE )  AS OPTION_PUT_SIDE
            ,IF(inc.id IS NOT NULL, inc.CUSTODIAN_ID, hst.CUSTODIAN_ID )  AS CUSTODIAN_ID
            ,IF(inc.id IS NOT NULL, inc.CUSTODIAN_NAME, hst.CUSTODIAN_NAME )  AS CUSTODIAN_NAME
            ,IF(inc.id IS NOT NULL, inc.BRANCH_ID, hst.BRANCH_ID )  AS BRANCH_ID
            ,IF(inc.id IS NOT NULL, inc.BRANCH_NAME, hst.BRANCH_NAME )  AS BRANCH_NAME
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_CATEGORY, hst.ACCOUNT_CATEGORY )  AS ACCOUNT_CATEGORY
            ,IF(inc.id IS NOT NULL, inc.WHT_RATE, hst.WHT_RATE )  AS WHT_RATE
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_pty_fix_account_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_pty_fix_account_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_pty_fix_account_df   select * from tmp_sahm_dwd.dwd_sas_pty_fix_account_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()