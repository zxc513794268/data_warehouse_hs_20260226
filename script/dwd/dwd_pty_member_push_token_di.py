#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_pty_member_push_token_di.py
# 程序版本 : V1.00
# Date    : 2025-05-14 06:44:33.386177
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_msgcenter_member_push_token_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_pty_member_push_token_di"
    source_table = "sahm_ods.ods_hs_msgcenter_member_push_token_di"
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
            id,
            member_id,
            imei,
            push_third_type,
            send_key,
            send_key_status,
            device_push_disabled,
            member_login,
            sell_client,
            app_type,
            app_version,
            lang,
            status,
            create_time,
            update_time,
            created_by,
            updated_by
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_msgcenter' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_push_token' AS source_eng_tab_name
            ,date_format(create_time,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_hs_msgcenter_member_push_token_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_pty_member_push_token_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.imei, hst.imei )  AS imei
            ,IF(inc.id IS NOT NULL, inc.push_third_type, hst.push_third_type )  AS push_third_type
            ,IF(inc.id IS NOT NULL, inc.send_key, hst.send_key )  AS send_key
            ,IF(inc.id IS NOT NULL, inc.send_key_status, hst.send_key_status )  AS send_key_status
            ,IF(inc.id IS NOT NULL, inc.device_push_disabled, hst.device_push_disabled )  AS device_push_disabled
            ,IF(inc.id IS NOT NULL, inc.member_login, hst.member_login )  AS member_login
            ,IF(inc.id IS NOT NULL, inc.sell_client, hst.sell_client )  AS sell_client
            ,IF(inc.id IS NOT NULL, inc.app_type, hst.app_type )  AS app_type
            ,IF(inc.id IS NOT NULL, inc.app_version, hst.app_version )  AS app_version
            ,IF(inc.id IS NOT NULL, inc.lang, hst.lang )  AS lang
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.create_time, hst.create_time )  AS create_time
            ,IF(inc.id IS NOT NULL, inc.update_time, hst.update_time )  AS update_time
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_pty_member_push_token_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
        ) hst
             FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()