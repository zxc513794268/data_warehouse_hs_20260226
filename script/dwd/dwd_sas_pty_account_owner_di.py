#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_pty_account_owner_di.py
# 程序版本 : V1.00
# Date    : 2023-12-19 12:12:34.358626
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_account_owner_di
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
    target_table = "sahm_dwd.dwd_sas_pty_account_owner_di"
    source_table = "sahm_ods.ods_ksa_broker_account_owner_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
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
            ACCOUNT_OWNER_NAME,
            BRANCH_CODE,
            GENDER,
            NATIONALITY,
            FOREIGN_FLAG,
            IDENTIFICATION_TYPE,
            IDENTIFICATION_CODE,
            RISK_LEVEL_FLAG,
            ACCOUNT_OWNER_STATUS,
            LOCAL_AREA_CODE,
            ORG_FLAG,
            TRADING_SYSTEM,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            ENSURE_PWD_VALID,
            CREDIT_RATIO,
            PASSWORD_DIGEST,
            PASSWORD_SALT,
            FROM_SOURCE_TYPE,
            FROM_SOURCE_ID,
            ID_BEGIN_DATE,
            ID_END_DATE,
            ACCOUNT_OPEN_DATE,
            ACCOUNT_CLOSE_DATE,
            STATEMENT_CATEGORY,
            ACCOUNT_LEVEL,
            ACCOUNT_CATEGORY_FLAG,
            RISK_RATIO,
            ACCOUNT_CREDIT_RATIO,
            QUERY_TOKEN,
            WHT_RATE,
            PURCHASE_POWER_FLAG,
            UNITED_CREDIT_LIMIT,
            UNITED_MARGIN_LIMIT,
            CN_MARGIN_LIMIT,
            UNITED_CREDIT_LIMIT_EXPDATE,
            UNITED_MARGIN_LIMIT_EXPDATE,
            FAIL_LOGIN_COUNT,
            LAST_FAIL_TIME,
            THIRD_ACCOUNT_NO,
            ENCRYPTED
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'ACCOUNT_OWNER' AS source_eng_tab_name
            ,OVERNIGHT_TRADING_FLAG
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_broker_account_owner_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_pty_account_owner_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_NAME, hst.ACCOUNT_OWNER_NAME )  AS ACCOUNT_OWNER_NAME
            ,IF(inc.id IS NOT NULL, inc.BRANCH_CODE, hst.BRANCH_CODE )  AS BRANCH_CODE
            ,IF(inc.id IS NOT NULL, inc.GENDER, hst.GENDER )  AS GENDER
            ,IF(inc.id IS NOT NULL, inc.NATIONALITY, hst.NATIONALITY )  AS NATIONALITY
            ,IF(inc.id IS NOT NULL, inc.FOREIGN_FLAG, hst.FOREIGN_FLAG )  AS FOREIGN_FLAG
            ,IF(inc.id IS NOT NULL, inc.IDENTIFICATION_TYPE, hst.IDENTIFICATION_TYPE )  AS IDENTIFICATION_TYPE
            ,IF(inc.id IS NOT NULL, inc.IDENTIFICATION_CODE, hst.IDENTIFICATION_CODE )  AS IDENTIFICATION_CODE
            ,IF(inc.id IS NOT NULL, inc.RISK_LEVEL_FLAG, hst.RISK_LEVEL_FLAG )  AS RISK_LEVEL_FLAG
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_STATUS, hst.ACCOUNT_OWNER_STATUS )  AS ACCOUNT_OWNER_STATUS
            ,IF(inc.id IS NOT NULL, inc.LOCAL_AREA_CODE, hst.LOCAL_AREA_CODE )  AS LOCAL_AREA_CODE
            ,IF(inc.id IS NOT NULL, inc.ORG_FLAG, hst.ORG_FLAG )  AS ORG_FLAG
            ,IF(inc.id IS NOT NULL, inc.TRADING_SYSTEM, hst.TRADING_SYSTEM )  AS TRADING_SYSTEM
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.ENSURE_PWD_VALID, hst.ENSURE_PWD_VALID )  AS ENSURE_PWD_VALID
            ,IF(inc.id IS NOT NULL, inc.CREDIT_RATIO, hst.CREDIT_RATIO )  AS CREDIT_RATIO
            ,IF(inc.id IS NOT NULL, inc.PASSWORD_DIGEST, hst.PASSWORD_DIGEST )  AS PASSWORD_DIGEST
            ,IF(inc.id IS NOT NULL, inc.PASSWORD_SALT, hst.PASSWORD_SALT )  AS PASSWORD_SALT
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_TYPE, hst.FROM_SOURCE_TYPE )  AS FROM_SOURCE_TYPE
            ,IF(inc.id IS NOT NULL, inc.FROM_SOURCE_ID, hst.FROM_SOURCE_ID )  AS FROM_SOURCE_ID
            ,IF(inc.id IS NOT NULL, inc.ID_BEGIN_DATE, hst.ID_BEGIN_DATE )  AS ID_BEGIN_DATE
            ,IF(inc.id IS NOT NULL, inc.ID_END_DATE, hst.ID_END_DATE )  AS ID_END_DATE
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OPEN_DATE, hst.ACCOUNT_OPEN_DATE )  AS ACCOUNT_OPEN_DATE
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_CLOSE_DATE, hst.ACCOUNT_CLOSE_DATE )  AS ACCOUNT_CLOSE_DATE
            ,IF(inc.id IS NOT NULL, inc.STATEMENT_CATEGORY, hst.STATEMENT_CATEGORY )  AS STATEMENT_CATEGORY
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_LEVEL, hst.ACCOUNT_LEVEL )  AS ACCOUNT_LEVEL
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_CATEGORY_FLAG, hst.ACCOUNT_CATEGORY_FLAG )  AS ACCOUNT_CATEGORY_FLAG
            ,IF(inc.id IS NOT NULL, inc.RISK_RATIO, hst.RISK_RATIO )  AS RISK_RATIO
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_CREDIT_RATIO, hst.ACCOUNT_CREDIT_RATIO )  AS ACCOUNT_CREDIT_RATIO
            ,IF(inc.id IS NOT NULL, inc.QUERY_TOKEN, hst.QUERY_TOKEN )  AS QUERY_TOKEN
            ,IF(inc.id IS NOT NULL, inc.WHT_RATE, hst.WHT_RATE )  AS WHT_RATE
            ,IF(inc.id IS NOT NULL, inc.PURCHASE_POWER_FLAG, hst.PURCHASE_POWER_FLAG )  AS PURCHASE_POWER_FLAG
            ,IF(inc.id IS NOT NULL, inc.UNITED_CREDIT_LIMIT, hst.UNITED_CREDIT_LIMIT )  AS UNITED_CREDIT_LIMIT
            ,IF(inc.id IS NOT NULL, inc.UNITED_MARGIN_LIMIT, hst.UNITED_MARGIN_LIMIT )  AS UNITED_MARGIN_LIMIT
            ,IF(inc.id IS NOT NULL, inc.CN_MARGIN_LIMIT, hst.CN_MARGIN_LIMIT )  AS CN_MARGIN_LIMIT
            ,IF(inc.id IS NOT NULL, inc.UNITED_CREDIT_LIMIT_EXPDATE, hst.UNITED_CREDIT_LIMIT_EXPDATE )  AS UNITED_CREDIT_LIMIT_EXPDATE
            ,IF(inc.id IS NOT NULL, inc.UNITED_MARGIN_LIMIT_EXPDATE, hst.UNITED_MARGIN_LIMIT_EXPDATE )  AS UNITED_MARGIN_LIMIT_EXPDATE
            ,IF(inc.id IS NOT NULL, inc.FAIL_LOGIN_COUNT, hst.FAIL_LOGIN_COUNT )  AS FAIL_LOGIN_COUNT
            ,IF(inc.id IS NOT NULL, inc.LAST_FAIL_TIME, hst.LAST_FAIL_TIME )  AS LAST_FAIL_TIME
            ,IF(inc.id IS NOT NULL, inc.THIRD_ACCOUNT_NO, hst.THIRD_ACCOUNT_NO )  AS THIRD_ACCOUNT_NO
            ,IF(inc.id IS NOT NULL, inc.ENCRYPTED, hst.ENCRYPTED )  AS ENCRYPTED
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name        
            ,IF(inc.id IS NOT NULL, inc.OVERNIGHT_TRADING_FLAG, hst.OVERNIGHT_TRADING_FLAG )  AS OVERNIGHT_TRADING_FLAG
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_pty_account_owner_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_pty_account_owner_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_pty_account_owner_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_pty_account_owner_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()