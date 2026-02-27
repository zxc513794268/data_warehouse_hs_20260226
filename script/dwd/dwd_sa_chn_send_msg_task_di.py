#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_chn_send_msg_task_di.py
# 程序版本 : V1.00
# Date    : 2024-07-16 11:42:13.116407
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_send_msg_task_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_chn_send_msg_task_di"
    source_table = "sahm_ods.ods_ksa_send_msg_task_di"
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
            comm_type,
            comm_sub_type,
            biz_category,
            task_name,
            sender_id,
            msg_template_id,
            send_type,
            send_option,
            receiver_type,
            receiver_value,
            expect_send_time,
            do_send_time,
            total_count,
            success_count,
            status,
            expire_date,
            created_date,
            created_by,
            updated_date,
            updated_by,
            flag_bit,
            features,
            member_type,
            activity_id,
            statistics
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_msgcenter' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'send_msg_task' AS source_eng_tab_name
            ,date_format(created_date,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_send_msg_task_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_chn_send_msg_task_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.comm_type, hst.comm_type )  AS comm_type
            ,IF(inc.id IS NOT NULL, inc.comm_sub_type, hst.comm_sub_type )  AS comm_sub_type
            ,IF(inc.id IS NOT NULL, inc.biz_category, hst.biz_category )  AS biz_category
            ,IF(inc.id IS NOT NULL, inc.task_name, hst.task_name )  AS task_name
            ,IF(inc.id IS NOT NULL, inc.sender_id, hst.sender_id )  AS sender_id
            ,IF(inc.id IS NOT NULL, inc.msg_template_id, hst.msg_template_id )  AS msg_template_id
            ,IF(inc.id IS NOT NULL, inc.send_type, hst.send_type )  AS send_type
            ,IF(inc.id IS NOT NULL, inc.send_option, hst.send_option )  AS send_option
            ,IF(inc.id IS NOT NULL, inc.receiver_type, hst.receiver_type )  AS receiver_type
            ,IF(inc.id IS NOT NULL, inc.receiver_value, hst.receiver_value )  AS receiver_value
            ,IF(inc.id IS NOT NULL, inc.expect_send_time, hst.expect_send_time )  AS expect_send_time
            ,IF(inc.id IS NOT NULL, inc.do_send_time, hst.do_send_time )  AS do_send_time
            ,IF(inc.id IS NOT NULL, inc.total_count, hst.total_count )  AS total_count
            ,IF(inc.id IS NOT NULL, inc.success_count, hst.success_count )  AS success_count
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.expire_date, hst.expire_date )  AS expire_date
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.member_type, hst.member_type )  AS member_type
            ,IF(inc.id IS NOT NULL, inc.activity_id, hst.activity_id )  AS activity_id
            ,IF(inc.id IS NOT NULL, inc.statistics, hst.statistics )  AS statistics
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sa_chn_send_msg_task_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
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