#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_hq_permission_address_info_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:19:52.655774
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_permission_hq_permission_address_info_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_hq_permission_address_info_df"
    source_table = "sahm_ods.ods_ksa_permission_hq_permission_address_info_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            type,
            sub_type,
            related_id,
            country,
            province,
            city,
            district,
            detail,
            address,
            postal_code,
            ext1,
            ext2,
            status,
            created_by,
            created_time,
            updated_by,
            updated_time,
            flag_bit
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_hq_permission' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'hq_permission_address_info' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_permission_hq_permission_address_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_hq_permission_address_info_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.type, hst.type )  AS type
            ,IF(inc.id IS NOT NULL, inc.sub_type, hst.sub_type )  AS sub_type
            ,IF(inc.id IS NOT NULL, inc.related_id, hst.related_id )  AS related_id
            ,IF(inc.id IS NOT NULL, inc.country, hst.country )  AS country
            ,IF(inc.id IS NOT NULL, inc.province, hst.province )  AS province
            ,IF(inc.id IS NOT NULL, inc.city, hst.city )  AS city
            ,IF(inc.id IS NOT NULL, inc.district, hst.district )  AS district
            ,IF(inc.id IS NOT NULL, inc.detail, hst.detail )  AS detail
            ,IF(inc.id IS NOT NULL, inc.address, hst.address )  AS address
            ,IF(inc.id IS NOT NULL, inc.postal_code, hst.postal_code )  AS postal_code
            ,IF(inc.id IS NOT NULL, inc.ext1, hst.ext1 )  AS ext1
            ,IF(inc.id IS NOT NULL, inc.ext2, hst.ext2 )  AS ext2
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_hq_permission_address_info_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_hq_permission_address_info_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_hq_permission_address_info_df   select * from tmp_sahm_dwd.dwd_sas_agt_hq_permission_address_info_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()