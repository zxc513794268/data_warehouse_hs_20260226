#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_pty_member_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:15:25.670237
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_member_member_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_pty_member_df"
    source_table = "sahm_ods.ods_ksa_member_member_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            hs_no,
            country_code,
            mobile,
            register_way,
            email,
            password,
            nick_name,
            trade_permission,
            avatar_path,
            status,
            locked_expire_time,
            locked,
            sell_client,
            sell_channel,
            features,
            features_version,
            flag_bit,
            flag_version,
            created_date,
            updated_date,
            member_type,
            salt
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_member' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_member_member_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_pty_member_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.hs_no, hst.hs_no )  AS hs_no
            ,IF(inc.id IS NOT NULL, inc.country_code, hst.country_code )  AS country_code
            ,IF(inc.id IS NOT NULL, inc.mobile, hst.mobile )  AS mobile
            ,IF(inc.id IS NOT NULL, inc.register_way, hst.register_way )  AS register_way
            ,IF(inc.id IS NOT NULL, inc.email, hst.email )  AS email
            ,IF(inc.id IS NOT NULL, inc.password, hst.password )  AS password
            ,IF(inc.id IS NOT NULL, inc.nick_name, hst.nick_name )  AS nick_name
            ,IF(inc.id IS NOT NULL, inc.trade_permission, hst.trade_permission )  AS trade_permission
            ,IF(inc.id IS NOT NULL, inc.avatar_path, hst.avatar_path )  AS avatar_path
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.locked_expire_time, hst.locked_expire_time )  AS locked_expire_time
            ,IF(inc.id IS NOT NULL, inc.locked, hst.locked )  AS locked
            ,IF(inc.id IS NOT NULL, inc.sell_client, hst.sell_client )  AS sell_client
            ,IF(inc.id IS NOT NULL, inc.sell_channel, hst.sell_channel )  AS sell_channel
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.member_type, hst.member_type )  AS member_type
            ,IF(inc.id IS NOT NULL, inc.salt, hst.salt )  AS salt
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_pty_member_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_pty_member_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_pty_member_df   select * from tmp_sahm_dwd.dwd_sas_pty_member_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()