#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_process_transfer_info_di.py
# 程序版本 : V1.00
# Date    : 2024-08-08 14:57:21.800116
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_process_transfer_info_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_process_transfer_info_di"
    source_table = "sahm_ods.ods_ksa_process_transfer_info_di"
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
            `id`,
            `process_id`,
            `node_code`,
            `node_desc`,
            `step_code`,
            `step_desc`,
            `status`,
            `process_type`,
            `target_type`,
            `target_id`,
            `features`,
            `member_id`,
            `send_by`,
            `send_time`,
            `receive_by`,
            `receive_role_code`,
            `receive_role_name`,
            `handle_by`,
            `handle_time`,
            `handle_remark`,
            `urgency`,
            `dispatch_mode`,
            `created_date`,
            `created_by`,
            `updated_date`,
            `updated_by`
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm_process' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'process_transfer_info' AS source_eng_tab_name
            ,date_format(created_date,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_process_transfer_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_agt_process_transfer_info_di PARTITION (ds)
    SELECT  IF(inc.`id` IS NOT NULL, inc.`id`, hst.`id`)   AS id
            ,IF(inc.id IS NOT NULL, inc.`process_id`, hst.`process_id` )  AS `process_id`
            ,IF(inc.id IS NOT NULL, inc.`node_code`, hst.`node_code` )  AS `node_code`
            ,IF(inc.id IS NOT NULL, inc.`node_desc`, hst.`node_desc` )  AS `node_desc`
            ,IF(inc.id IS NOT NULL, inc.`step_code`, hst.`step_code` )  AS `step_code`
            ,IF(inc.id IS NOT NULL, inc.`step_desc`, hst.`step_desc` )  AS `step_desc`
            ,IF(inc.id IS NOT NULL, inc.`status`, hst.`status` )  AS `status`
            ,IF(inc.id IS NOT NULL, inc.`process_type`, hst.`process_type` )  AS `process_type`
            ,IF(inc.id IS NOT NULL, inc.`target_type`, hst.`target_type` )  AS `target_type`
            ,IF(inc.id IS NOT NULL, inc.`target_id`, hst.`target_id` )  AS `target_id`
            ,IF(inc.id IS NOT NULL, inc.`features`, hst.`features` )  AS `features`
            ,IF(inc.id IS NOT NULL, inc.`member_id`, hst.`member_id` )  AS `member_id`
            ,IF(inc.id IS NOT NULL, inc.`send_by`, hst.`send_by` )  AS `send_by`
            ,IF(inc.id IS NOT NULL, inc.`send_time`, hst.`send_time` )  AS `send_time`
            ,IF(inc.id IS NOT NULL, inc.`receive_by`, hst.`receive_by` )  AS `receive_by`
            ,IF(inc.id IS NOT NULL, inc.`receive_role_code`, hst.`receive_role_code` )  AS `receive_role_code`
            ,IF(inc.id IS NOT NULL, inc.`receive_role_name`, hst.`receive_role_name` )  AS `receive_role_name`
            ,IF(inc.id IS NOT NULL, inc.`handle_by`, hst.`handle_by` )  AS `handle_by`
            ,IF(inc.id IS NOT NULL, inc.`handle_time`, hst.`handle_time` )  AS `handle_time`
            ,IF(inc.id IS NOT NULL, inc.`handle_remark`, hst.`handle_remark` )  AS `handle_remark`
            ,IF(inc.id IS NOT NULL, inc.`urgency`, hst.`urgency` )  AS `urgency`
            ,IF(inc.id IS NOT NULL, inc.`dispatch_mode`, hst.`dispatch_mode` )  AS `dispatch_mode`
            ,IF(inc.id IS NOT NULL, inc.`created_date`, hst.`created_date` )  AS `created_date`
            ,IF(inc.id IS NOT NULL, inc.`created_by`, hst.`created_by` )  AS `created_by`
            ,IF(inc.id IS NOT NULL, inc.`updated_date`, hst.`updated_date` )  AS `updated_date`
            ,IF(inc.id IS NOT NULL, inc.`updated_by`, hst.`updated_by` )  AS `updated_by`
            ,IF(inc.id IS NOT NULL, inc.`load_time`, hst.`load_time` )  AS `load_time`
            ,IF(inc.id IS NOT NULL, inc.`source_sys_ident`, hst.`source_sys_ident` )  AS `source_sys_ident`
            ,IF(inc.id IS NOT NULL, inc.`source_inst`, hst.`source_inst` )  AS `source_inst`
            ,IF(inc.id IS NOT NULL, inc.`source_eng_tab_name`, hst.`source_eng_tab_name` )  AS `source_eng_tab_name`
            ,IF(inc.id IS NOT NULL, inc.`ds`, hst.`ds` )  AS `ds`

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sas_agt_process_transfer_info_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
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