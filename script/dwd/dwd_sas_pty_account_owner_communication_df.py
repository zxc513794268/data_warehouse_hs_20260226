#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_pty_account_owner_communication_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:17:29.349067
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_broker_account_owner_communication_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_pty_account_owner_communication_df"
    source_table = "sahm_ods.ods_ksa_broker_account_owner_communication_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            ID,
            substr(account_owner_id ,2) as client_id,
            ACCOUNT_OWNER_ID,
            ADDRESS_NO,
            RECIPIENT,
            RECIPIENT_CHINESE_NAME,
            CONTACT_ADDRESS,
            CONTACT_CHINESE_ADDRESS,
            MOBILE_PHONE,
            CITY_CODE,
            CONTACT_PHONE,
            HOME_PHONE,
            OFFICE_PHONE,
            FIX,
            EMAIL,
            WECHAT,
            INTERNAL_REMARK,
            VERIFY_MD5,
            FLAG_BIT,
            FEATURES,
            CREATE_TIME,
            UPDATE_TIME,
            STATUS,
            PHONE_AREA_CODE,
            ENCRYPTED
            ,CURRENT_TIMESTAMP as load_time
            ,'{db_var}' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'ACCOUNT_OWNER_COMMUNICATION' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_broker_account_owner_communication_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_pty_account_owner_communication_df stored as parquet as
    SELECT  IF(inc.ID IS NOT NULL, inc.ID, hst.ID)   AS id
            ,IF(inc.id IS NOT NULL, inc.CLIENT_ID, hst.CLIENT_ID )  AS CLIENT_ID
            ,IF(inc.id IS NOT NULL, inc.ACCOUNT_OWNER_ID, hst.ACCOUNT_OWNER_ID )  AS ACCOUNT_OWNER_ID
            ,IF(inc.id IS NOT NULL, inc.ADDRESS_NO, hst.ADDRESS_NO )  AS ADDRESS_NO
            ,IF(inc.id IS NOT NULL, inc.RECIPIENT, hst.RECIPIENT )  AS RECIPIENT
            ,IF(inc.id IS NOT NULL, inc.RECIPIENT_CHINESE_NAME, hst.RECIPIENT_CHINESE_NAME )  AS RECIPIENT_CHINESE_NAME
            ,IF(inc.id IS NOT NULL, inc.CONTACT_ADDRESS, hst.CONTACT_ADDRESS )  AS CONTACT_ADDRESS
            ,IF(inc.id IS NOT NULL, inc.CONTACT_CHINESE_ADDRESS, hst.CONTACT_CHINESE_ADDRESS )  AS CONTACT_CHINESE_ADDRESS
            ,IF(inc.id IS NOT NULL, inc.MOBILE_PHONE, hst.MOBILE_PHONE )  AS MOBILE_PHONE
            ,IF(inc.id IS NOT NULL, inc.CITY_CODE, hst.CITY_CODE )  AS CITY_CODE
            ,IF(inc.id IS NOT NULL, inc.CONTACT_PHONE, hst.CONTACT_PHONE )  AS CONTACT_PHONE
            ,IF(inc.id IS NOT NULL, inc.HOME_PHONE, hst.HOME_PHONE )  AS HOME_PHONE
            ,IF(inc.id IS NOT NULL, inc.OFFICE_PHONE, hst.OFFICE_PHONE )  AS OFFICE_PHONE
            ,IF(inc.id IS NOT NULL, inc.FIX, hst.FIX )  AS FIX
            ,IF(inc.id IS NOT NULL, inc.EMAIL, hst.EMAIL )  AS EMAIL
            ,IF(inc.id IS NOT NULL, inc.WECHAT, hst.WECHAT )  AS WECHAT
            ,IF(inc.id IS NOT NULL, inc.INTERNAL_REMARK, hst.INTERNAL_REMARK )  AS INTERNAL_REMARK
            ,IF(inc.id IS NOT NULL, inc.VERIFY_MD5, hst.VERIFY_MD5 )  AS VERIFY_MD5
            ,IF(inc.id IS NOT NULL, inc.FLAG_BIT, hst.FLAG_BIT )  AS FLAG_BIT
            ,IF(inc.id IS NOT NULL, inc.FEATURES, hst.FEATURES )  AS FEATURES
            ,IF(inc.id IS NOT NULL, inc.CREATE_TIME, hst.CREATE_TIME )  AS CREATE_TIME
            ,IF(inc.id IS NOT NULL, inc.UPDATE_TIME, hst.UPDATE_TIME )  AS UPDATE_TIME
            ,IF(inc.id IS NOT NULL, inc.STATUS, hst.STATUS )  AS STATUS
            ,IF(inc.id IS NOT NULL, inc.PHONE_AREA_CODE, hst.PHONE_AREA_CODE )  AS PHONE_AREA_CODE
            ,IF(inc.id IS NOT NULL, inc.ENCRYPTED, hst.ENCRYPTED )  AS ENCRYPTED
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_pty_account_owner_communication_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_pty_account_owner_communication_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_pty_account_owner_communication_df   select * from tmp_sahm_dwd.dwd_sas_pty_account_owner_communication_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()