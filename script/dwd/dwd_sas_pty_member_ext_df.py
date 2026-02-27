#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_pty_member_ext_df.py
# 程序版本 : V1.00
# Date    : 2025-05-28 12:56:34.296022
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_member_ext_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_pty_member_ext_df"
    source_table = "sahm_ods.ods_ksa_member_ext_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            invited_code,
            third_type,
            third_uid,
            third_ext,
            cs_staff,
            third_channel_type,
            third_channel_id,
            activity_id,
            last_change_login_pwd_date,
            last_plat_login_time,
            created_time,
            updated_time,
            ext_features
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_member' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_ext' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_member_ext_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_pty_member_ext_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.invited_code, hst.invited_code )  AS invited_code
            ,IF(inc.id IS NOT NULL, inc.third_type, hst.third_type )  AS third_type
            ,IF(inc.id IS NOT NULL, inc.third_uid, hst.third_uid )  AS third_uid
            ,IF(inc.id IS NOT NULL, inc.third_ext, hst.third_ext )  AS third_ext
            ,IF(inc.id IS NOT NULL, inc.cs_staff, hst.cs_staff )  AS cs_staff
            ,IF(inc.id IS NOT NULL, inc.third_channel_type, hst.third_channel_type )  AS third_channel_type
            ,IF(inc.id IS NOT NULL, inc.third_channel_id, hst.third_channel_id )  AS third_channel_id
            ,IF(inc.id IS NOT NULL, inc.activity_id, hst.activity_id )  AS activity_id
            ,IF(inc.id IS NOT NULL, inc.last_change_login_pwd_date, hst.last_change_login_pwd_date )  AS last_change_login_pwd_date
            ,IF(inc.id IS NOT NULL, inc.last_plat_login_time, hst.last_plat_login_time )  AS last_plat_login_time
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.ext_features, hst.ext_features )  AS ext_features
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_pty_member_ext_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_pty_member_ext_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_pty_member_ext_df   select * from tmp_sahm_dwd.dwd_sas_pty_member_ext_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()