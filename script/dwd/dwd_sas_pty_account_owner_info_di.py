#!/usr/bin/python
# -*- coding: utf-8 -*-
# *************************************************************************************************
# 程序名称 : dwd_sas_pty_account_owner_info_di.py
# 程序版本 : V1.00
# Date    : 2023-12-19 12:12:16.537431
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_account_owner_info_di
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
    target_table = "sahm_dwd.dwd_sas_pty_account_owner_info_di"
    source_table = "sahm_ods.ods_ksa_broker_account_owner_info_di"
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
            BRANCH_CODE,
            BIRTHDAY,
            NATIVE_PLACE,
            CONFIRM_DATE,
            ENGLISH_NAME,
            ZIP_CODE,
            TEMPLATE_NO,
            TELEPHONE,
            MOBILE_PHONE,
            EMAIL,
            ID_CARD_ADDRESS,
            INCOME_YEAR,
            STATEMENT_NOTE_CYCLE,
            RISK_FLAG,
            COMPANY_NAME,
            OFFICE_ADDRESS,
            OFFICE_ZIPCODE,
            INTERNAL_REMARK,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME,
            UPDATE_TIME,
            INVESTOR_ID_FROM_BROKER,
            FIRST_ENGLISH_NAME,
            MIDDLE_ENGLISH_NAME,
            LAST_ENGLISH_NAME,
            CHINESE_NAME,
            IDENTIFICATION_COUNTRY_CODE,
            INVESTOR_ID_FROM_BROKER_STATUS,
            BCAN_AGREE,
            TTEP_FIRM_ID,
            PHONE_AREA_CODE,
            ENCRYPTED,
            BIRTH_DATE,
            SHARIAH_TYPE,
            PI_FLAG,
            VAT_NUMBER,
            ADDITIONAL_ID
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'ACCOUNT_OWNER_INFO' AS source_eng_tab_name
            ,'{execution_date}' as ds 
        FROM  sahm_ods.ods_ksa_broker_account_owner_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = f"""
    create table  tmp_sahm_dwd.dwd_sas_pty_account_owner_info_di stored as parquet as 
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.BRANCH_CODE, hst.BRANCH_CODE )  AS BRANCH_CODE
            ,IF(inc.id IS NOT NULL, inc.BIRTHDAY, hst.BIRTHDAY )  AS BIRTHDAY
            ,IF(inc.id IS NOT NULL, inc.NATIVE_PLACE, hst.NATIVE_PLACE )  AS NATIVE_PLACE
            ,IF(inc.id IS NOT NULL, inc.CONFIRM_DATE, hst.CONFIRM_DATE )  AS CONFIRM_DATE
            ,IF(inc.id IS NOT NULL, inc.ENGLISH_NAME, hst.ENGLISH_NAME )  AS ENGLISH_NAME
            ,IF(inc.id IS NOT NULL, inc.ZIP_CODE, hst.ZIP_CODE )  AS ZIP_CODE
            ,IF(inc.id IS NOT NULL, inc.TEMPLATE_NO, hst.TEMPLATE_NO )  AS TEMPLATE_NO
            ,IF(inc.id IS NOT NULL, inc.TELEPHONE, hst.TELEPHONE )  AS TELEPHONE
            ,IF(inc.id IS NOT NULL, inc.MOBILE_PHONE, hst.MOBILE_PHONE )  AS MOBILE_PHONE
            ,IF(inc.id IS NOT NULL, inc.EMAIL, hst.EMAIL )  AS EMAIL
            ,IF(inc.id IS NOT NULL, inc.ID_CARD_ADDRESS, hst.ID_CARD_ADDRESS )  AS ID_CARD_ADDRESS
            ,IF(inc.id IS NOT NULL, inc.INCOME_YEAR, hst.INCOME_YEAR )  AS INCOME_YEAR
            ,IF(inc.id IS NOT NULL, inc.STATEMENT_NOTE_CYCLE, hst.STATEMENT_NOTE_CYCLE )  AS STATEMENT_NOTE_CYCLE
            ,IF(inc.id IS NOT NULL, inc.RISK_FLAG, hst.RISK_FLAG )  AS RISK_FLAG
            ,IF(inc.id IS NOT NULL, inc.COMPANY_NAME, hst.COMPANY_NAME )  AS COMPANY_NAME
            ,IF(inc.id IS NOT NULL, inc.OFFICE_ADDRESS, hst.OFFICE_ADDRESS )  AS OFFICE_ADDRESS
            ,IF(inc.id IS NOT NULL, inc.OFFICE_ZIPCODE, hst.OFFICE_ZIPCODE )  AS OFFICE_ZIPCODE
            ,IF(inc.id IS NOT NULL, inc.INTERNAL_REMARK, hst.INTERNAL_REMARK )  AS INTERNAL_REMARK
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME, hst.CREATE_TIME )  AS CREATE_TIME
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME, hst.UPDATE_TIME )  AS UPDATE_TIME
            ,IF(inc.id IS NOT NULL, inc.INVESTOR_ID_FROM_BROKER, hst.INVESTOR_ID_FROM_BROKER )  AS INVESTOR_ID_FROM_BROKER
            ,IF(inc.id IS NOT NULL, inc.FIRST_ENGLISH_NAME, hst.FIRST_ENGLISH_NAME )  AS FIRST_ENGLISH_NAME
            ,IF(inc.id IS NOT NULL, inc.MIDDLE_ENGLISH_NAME, hst.MIDDLE_ENGLISH_NAME )  AS MIDDLE_ENGLISH_NAME
            ,IF(inc.id IS NOT NULL, inc.LAST_ENGLISH_NAME, hst.LAST_ENGLISH_NAME )  AS LAST_ENGLISH_NAME
            ,IF(inc.id IS NOT NULL, inc.CHINESE_NAME, hst.CHINESE_NAME )  AS CHINESE_NAME
            ,IF(inc.id IS NOT NULL, inc.IDENTIFICATION_COUNTRY_CODE, hst.IDENTIFICATION_COUNTRY_CODE )  AS IDENTIFICATION_COUNTRY_CODE
            ,IF(inc.id IS NOT NULL, inc.INVESTOR_ID_FROM_BROKER_STATUS, hst.INVESTOR_ID_FROM_BROKER_STATUS )  AS INVESTOR_ID_FROM_BROKER_STATUS
            ,IF(inc.id IS NOT NULL, inc.BCAN_AGREE, hst.BCAN_AGREE )  AS BCAN_AGREE
            ,IF(inc.id IS NOT NULL, inc.TTEP_FIRM_ID, hst.TTEP_FIRM_ID )  AS TTEP_FIRM_ID
            ,IF(inc.id IS NOT NULL, inc.PHONE_AREA_CODE, hst.PHONE_AREA_CODE )  AS PHONE_AREA_CODE
            ,IF(inc.id IS NOT NULL, inc.ENCRYPTED, hst.ENCRYPTED )  AS ENCRYPTED
            ,IF(inc.id IS NOT NULL, inc.BIRTH_DATE, hst.BIRTH_DATE )  AS BIRTH_DATE
            ,IF(inc.id IS NOT NULL, inc.SHARIAH_TYPE, hst.SHARIAH_TYPE )  AS SHARIAH_TYPE
            ,IF(inc.id IS NOT NULL, inc.PI_FLAG, hst.PI_FLAG )  AS PI_FLAG
            ,IF(inc.id IS NOT NULL, inc.VAT_NUMBER, hst.VAT_NUMBER )  AS VAT_NUMBER
            ,IF(inc.id IS NOT NULL, inc.ADDITIONAL_ID, hst.ADDITIONAL_ID )  AS ADDITIONAL_ID
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,'{execution_date}'  AS ds

    FROM (select * from sahm_dwd.dwd_sas_pty_account_owner_info_di where ds='{pre_execution_date}' ) hst 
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
    drop_sql = f"drop table if exists tmp_sahm_dwd.dwd_sas_pty_account_owner_info_di"
    print(f'删除临时表的sql：\n{drop_sql}')
    spark.sql(drop_sql)
    # 创建临时表
    print(f'tmp_sql:\n{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = """INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_pty_account_owner_info_di  partition(ds) select * from tmp_sahm_dwd.dwd_sas_pty_account_owner_info_di"""
    print("insert_sql:\n", insert_sql)
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()