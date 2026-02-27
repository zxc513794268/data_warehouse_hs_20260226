#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_chn_email_message_di.py
# 程序版本 : V1.00
# Date    : 2024-07-16 12:03:27.735399
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_email_message_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_chn_email_message_di"
    source_table = "sahm_ods.ods_ksa_email_message_di"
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
            email,
            copy,
            subject,
            template_id,
            template_params,
            mask_content,
            src_content,
            attache_path,
            status,
            send_by,
            biz_type,
            msg_task_id,
            event_log_id,
            created_date,
            updated_date,
            remark,
            member_type,
            created_by,
            updated_by
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_msgcenter' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'email_message' AS source_eng_tab_name
            ,date_format(created_date,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_email_message_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_chn_email_message_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.email, hst.email )  AS email
            ,IF(inc.id IS NOT NULL, inc.copy, hst.copy )  AS copy
            ,IF(inc.id IS NOT NULL, inc.subject, hst.subject )  AS subject
            ,IF(inc.id IS NOT NULL, inc.template_id, hst.template_id )  AS template_id
            ,IF(inc.id IS NOT NULL, inc.template_params, hst.template_params )  AS template_params
            ,IF(inc.id IS NOT NULL, inc.mask_content, hst.mask_content )  AS mask_content
            ,IF(inc.id IS NOT NULL, inc.src_content, hst.src_content )  AS src_content
            ,IF(inc.id IS NOT NULL, inc.attache_path, hst.attache_path )  AS attache_path
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.send_by, hst.send_by )  AS send_by
            ,IF(inc.id IS NOT NULL, inc.biz_type, hst.biz_type )  AS biz_type
            ,IF(inc.id IS NOT NULL, inc.msg_task_id, hst.msg_task_id )  AS msg_task_id
            ,IF(inc.id IS NOT NULL, inc.event_log_id, hst.event_log_id )  AS event_log_id
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.member_type, hst.member_type )  AS member_type
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sa_chn_email_message_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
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