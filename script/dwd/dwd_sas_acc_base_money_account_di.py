#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_acc_base_money_account_di.py
# 程序版本 : V1.00
# Date    : 2023-12-19 12:13:16.687713
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_borker_base_money_account_di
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
    target_table = "sahm_dwd.dwd_sas_acc_base_money_account_di"
    source_table = "sahm_ods.ods_ksa_borker_base_money_account_di"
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
            substr(account_owner_id ,2) as client_id,
            ACCOUNT_OWNER_ID,
            PRIORITY_LEVEL,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME_UTC,
            UPDATE_TIME_UTC,
            MONEY_ACCOUNT_TYPE,
            MONEY_ACCOUNT_NAME,
            MONEY_ACCOUNT_CATEGORY,
            ACCOUNT_LIMIT_FLAG,
            MONEY_ACCOUNT_STATUS,
            ACCOUNT_ASSET_LEVEL,
            OPEN_DATE,
            CLOSE_DATE,
            REMARKS,
            ACCOUNT_MARKED_FLAG,
            NEW_BASE_MONEY_ID
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'BASE_MONEY_ACCOUNT' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_borker_base_money_account_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_acc_base_money_account_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.PRIORITY_LEVEL, hst.PRIORITY_LEVEL )  AS PRIORITY_LEVEL
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME_UTC, hst.CREATE_TIME_UTC )  AS CREATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME_UTC, hst.UPDATE_TIME_UTC )  AS UPDATE_TIME_UTC
            ,IF(inc.id IS NOT NULL, inc.MONEY_ACCOUNT_TYPE, hst.MONEY_ACCOUNT_TYPE )  AS MONEY_ACCOUNT_TYPE
            ,IF(inc.id IS NOT NULL, inc.MONEY_ACCOUNT_NAME, hst.MONEY_ACCOUNT_NAME )  AS MONEY_ACCOUNT_NAME
            ,IF(inc.id IS NOT NULL, inc.MONEY_ACCOUNT_CATEGORY, hst.MONEY_ACCOUNT_CATEGORY )  AS MONEY_ACCOUNT_CATEGORY
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_LIMIT_FLAG, hst.ACCOUNT_LIMIT_FLAG )  AS ACCOUNT_LIMIT_FLAG
            ,IF(inc.id IS NOT NULL, inc.MONEY_ACCOUNT_STATUS, hst.MONEY_ACCOUNT_STATUS )  AS MONEY_ACCOUNT_STATUS
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_ASSET_LEVEL, hst.ACCOUNT_ASSET_LEVEL )  AS ACCOUNT_ASSET_LEVEL
            ,IF(inc.id IS NOT NULL, inc.OPEN_DATE, hst.OPEN_DATE )  AS OPEN_DATE
            ,IF(inc.id IS NOT NULL, inc.CLOSE_DATE, hst.CLOSE_DATE )  AS CLOSE_DATE
            ,IF(inc.id IS NOT NULL, inc.REMARKS, hst.REMARKS )  AS REMARKS
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_MARKED_FLAG, hst.ACCOUNT_MARKED_FLAG )  AS ACCOUNT_MARKED_FLAG
            ,IF(inc.id IS NOT NULL, inc.NEW_BASE_MONEY_ID, hst.NEW_BASE_MONEY_ID )  AS NEW_BASE_MONEY_ID
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_acc_base_money_account_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_acc_base_money_account_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_acc_base_money_account_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_acc_base_money_account_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()