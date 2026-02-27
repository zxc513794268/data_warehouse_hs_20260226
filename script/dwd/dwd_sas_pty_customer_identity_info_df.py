#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_pty_customer_identity_info_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:16:52.828786
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_cif_customer_identity_info_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_pty_customer_identity_info_df"
    source_table = "sahm_ods.ods_ksa_cif_customer_identity_info_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            related_type,
            related_id,
            id_kind,
            id_no,
            id_card_front,
            id_card_back,
            id_card_address,
            id_no_end_date,
            id_no_date,
            validity_period,
            issuing_authority,
            issue_certificate_place,
            main_flag,
            features,
            features_version,
            status,
            created_by,
            created_time,
            updated_by,
            updated_time,
            birth_date_hijri_str
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cif' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'customer_identity_info' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_cif_customer_identity_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_pty_customer_identity_info_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.related_type, hst.related_type )  AS related_type
            ,IF(inc.id IS NOT NULL, inc.related_id, hst.related_id )  AS related_id
            ,IF(inc.id IS NOT NULL, inc.id_kind, hst.id_kind )  AS id_kind
            ,IF(inc.id IS NOT NULL, inc.id_no, hst.id_no )  AS id_no
            ,IF(inc.id IS NOT NULL, inc.id_card_front, hst.id_card_front )  AS id_card_front
            ,IF(inc.id IS NOT NULL, inc.id_card_back, hst.id_card_back )  AS id_card_back
            ,IF(inc.id IS NOT NULL, inc.id_card_address, hst.id_card_address )  AS id_card_address
            ,IF(inc.id IS NOT NULL, inc.id_no_end_date, hst.id_no_end_date )  AS id_no_end_date
            ,IF(inc.id IS NOT NULL, inc.id_no_date, hst.id_no_date )  AS id_no_date
            ,IF(inc.id IS NOT NULL, inc.validity_period, hst.validity_period )  AS validity_period
            ,IF(inc.id IS NOT NULL, inc.issuing_authority, hst.issuing_authority )  AS issuing_authority
            ,IF(inc.id IS NOT NULL, inc.issue_certificate_place, hst.issue_certificate_place )  AS issue_certificate_place
            ,IF(inc.id IS NOT NULL, inc.main_flag, hst.main_flag )  AS main_flag
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.birth_date_hijri_str, hst.birth_date_hijri_str )  AS birth_date_hijri_str
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_pty_customer_identity_info_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_pty_customer_identity_info_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_pty_customer_identity_info_df   select * from tmp_sahm_dwd.dwd_sas_pty_customer_identity_info_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()