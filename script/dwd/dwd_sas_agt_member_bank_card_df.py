#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_member_bank_card_df.py
# 程序版本 : V1.00
# Date    : 2024-08-29 09:46:05.832884
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_money_member_bank_card_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_member_bank_card_df"
    source_table = "sahm_ods.ods_ksa_money_member_bank_card_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            bank_name,
            bank_name_en,
            branch_bank_name,
            bank_type,
            region_code,
            bank_info_id,
            member_id,
            card_no,
            account_name,
            bank_bic,
            swift_code,
            currency_bit,
            status,
            flag_bit,
            flag_version,
            features,
            features_version,
            payee_address,
            bank_address,
            created_date,
            created_by,
            updated_date,
            updated_by,
            cert_images
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm_money' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_bank_card' AS source_eng_tab_name
            ,iban
            ,bank_acc_no
        FROM  sahm_ods.ods_ksa_money_member_bank_card_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_member_bank_card_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.bank_name, hst.bank_name )  AS bank_name
            ,IF(inc.id IS NOT NULL, inc.bank_name_en, hst.bank_name_en )  AS bank_name_en
            ,IF(inc.id IS NOT NULL, inc.branch_bank_name, hst.branch_bank_name )  AS branch_bank_name
            ,IF(inc.id IS NOT NULL, inc.bank_type, hst.bank_type )  AS bank_type
            ,IF(inc.id IS NOT NULL, inc.region_code, hst.region_code )  AS region_code
            ,IF(inc.id IS NOT NULL, inc.bank_info_id, hst.bank_info_id )  AS bank_info_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.card_no, hst.card_no )  AS card_no
            ,IF(inc.id IS NOT NULL, inc.account_name, hst.account_name )  AS account_name
            ,IF(inc.id IS NOT NULL, inc.bank_bic, hst.bank_bic )  AS bank_bic
            ,IF(inc.id IS NOT NULL, inc.swift_code, hst.swift_code )  AS swift_code
            ,IF(inc.id IS NOT NULL, inc.currency_bit, hst.currency_bit )  AS currency_bit
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.payee_address, hst.payee_address )  AS payee_address
            ,IF(inc.id IS NOT NULL, inc.bank_address, hst.bank_address )  AS bank_address
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.cert_images, hst.cert_images )  AS cert_images
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.iban, hst.iban )  AS iban
            ,IF(inc.id IS NOT NULL, inc.bank_acc_no, hst.bank_acc_no )  AS bank_acc_no
    FROM sahm_dwd.dwd_sas_agt_member_bank_card_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_member_bank_card_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_member_bank_card_df   select * from tmp_sahm_dwd.dwd_sas_agt_member_bank_card_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()