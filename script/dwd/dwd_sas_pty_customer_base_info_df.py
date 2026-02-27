#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_pty_customer_base_info_df.py
# 程序版本 : V1.00
# Date    : 2025-10-24 04:49:32.459156
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_cif_customer_base_info_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_pty_customer_base_info_df"
    source_table = "sahm_ods.ods_ksa_cif_customer_base_info_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            hs_no,
            customer_type,
            name,
            english_name,
            email,
            mobile_code,
            mobile,
            nationality_code,
            gender,
            birth_date,
            opened_time,
            opened_type,
            flag_bit,
            flag_version,
            features,
            features_version,
            status,
            created_by,
            created_time,
            updated_by,
            updated_time,
            market_flag,
            source
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cif' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'customer_base_info' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_cif_customer_base_info_di  as t1
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_pty_customer_base_info_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.hs_no, hst.hs_no )  AS hs_no
            ,IF(inc.id IS NOT NULL, inc.customer_type, hst.customer_type )  AS customer_type
            ,IF(inc.id IS NOT NULL, inc.name, hst.name )  AS name
            ,IF(inc.id IS NOT NULL, inc.english_name, hst.english_name )  AS english_name
            ,IF(inc.id IS NOT NULL, inc.email, hst.email )  AS email
            ,IF(inc.id IS NOT NULL, inc.mobile_code, hst.mobile_code )  AS mobile_code
            ,IF(inc.id IS NOT NULL, inc.mobile, hst.mobile )  AS mobile
            ,IF(inc.id IS NOT NULL, inc.nationality_code, hst.nationality_code )  AS nationality_code
            ,IF(inc.id IS NOT NULL, inc.gender, hst.gender )  AS gender
            ,IF(inc.id IS NOT NULL, inc.birth_date, hst.birth_date )  AS birth_date
            ,IF(inc.id IS NOT NULL, inc.opened_time, hst.opened_time )  AS opened_time
            ,IF(inc.id IS NOT NULL, inc.opened_type, hst.opened_type )  AS opened_type
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.market_flag, hst.market_flag )  AS market_flag
            ,IF(inc.id IS NOT NULL, inc.source, hst.source )  AS source
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_pty_customer_base_info_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_pty_customer_base_info_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_pty_customer_base_info_df   select * from tmp_sahm_dwd.dwd_sas_pty_customer_base_info_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()