#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_mkt_invite_task_info_df.py
# 程序版本 : V1.00
# Date    : 2025-05-14 14:12:55.075948
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_activity_invite_task_info_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_mkt_invite_task_info_df"
    source_table = "sahm_ods.ods_hs_activity_invite_task_info_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            activity_id,
            name,
            biz_type,
            order_no,
            task_limit_config,
            status,
            remark,
            created_by,
            created_time,
            updated_by,
            updated_time,
            task_rule_id
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_activity' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'invite_task_info' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_hs_activity_invite_task_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sa_mkt_invite_task_info_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.activity_id, hst.activity_id )  AS activity_id
            ,IF(inc.id IS NOT NULL, inc.name, hst.name )  AS name
            ,IF(inc.id IS NOT NULL, inc.biz_type, hst.biz_type )  AS biz_type
            ,IF(inc.id IS NOT NULL, inc.order_no, hst.order_no )  AS order_no
            ,IF(inc.id IS NOT NULL, inc.task_limit_config, hst.task_limit_config )  AS task_limit_config
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.task_rule_id, hst.task_rule_id )  AS task_rule_id
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sa_mkt_invite_task_info_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sa_mkt_invite_task_info_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sa_mkt_invite_task_info_df   select * from tmp_sahm_dwd.dwd_sa_mkt_invite_task_info_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()