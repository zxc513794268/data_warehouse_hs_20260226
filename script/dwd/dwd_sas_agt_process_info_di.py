#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_process_info_di.py
# 程序版本 : V1.00
# Date    : 2024-08-08 15:07:25.929072
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_process_info_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_process_info_di"
    source_table = "sahm_ods.ods_ksa_process_info_di"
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
            `member_id`,
            `process_type`,
            `process_desc`,
            `status`,
            `remark`,
            `operator_remark`,
            `target_type`,
            `target_id`,
            `latest_id`,
            `features`,
            `start_time`,
            `end_time`,
            `sell_client`,
            `sell_channel`,
            `register_channel`,
            `flag_bit`,
            `flag_version`,
            `created_by`,
            `created_time`,
            `updated_by`,
            `updated_time`
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm_process' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'process_info' AS source_eng_tab_name
            ,date_format(created_time,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_process_info_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sas_agt_process_info_di PARTITION (ds)
    SELECT  IF(inc.`id` IS NOT NULL, inc.`id`, hst.`id`)   AS id
            ,IF(inc.id IS NOT NULL, inc.`member_id`, hst.`member_id` )  AS `member_id`
            ,IF(inc.id IS NOT NULL, inc.`process_type`, hst.`process_type` )  AS `process_type`
            ,IF(inc.id IS NOT NULL, inc.`process_desc`, hst.`process_desc` )  AS `process_desc`
            ,IF(inc.id IS NOT NULL, inc.`status`, hst.`status` )  AS `status`
            ,IF(inc.id IS NOT NULL, inc.`remark`, hst.`remark` )  AS `remark`
            ,IF(inc.id IS NOT NULL, inc.`operator_remark`, hst.`operator_remark` )  AS `operator_remark`
            ,IF(inc.id IS NOT NULL, inc.`target_type`, hst.`target_type` )  AS `target_type`
            ,IF(inc.id IS NOT NULL, inc.`target_id`, hst.`target_id` )  AS `target_id`
            ,IF(inc.id IS NOT NULL, inc.`latest_id`, hst.`latest_id` )  AS `latest_id`
            ,IF(inc.id IS NOT NULL, inc.`features`, hst.`features` )  AS `features`
            ,IF(inc.id IS NOT NULL, inc.`start_time`, hst.`start_time` )  AS `start_time`
            ,IF(inc.id IS NOT NULL, inc.`end_time`, hst.`end_time` )  AS `end_time`
            ,IF(inc.id IS NOT NULL, inc.`sell_client`, hst.`sell_client` )  AS `sell_client`
            ,IF(inc.id IS NOT NULL, inc.`sell_channel`, hst.`sell_channel` )  AS `sell_channel`
            ,IF(inc.id IS NOT NULL, inc.`register_channel`, hst.`register_channel` )  AS `register_channel`
            ,IF(inc.id IS NOT NULL, inc.`flag_bit`, hst.`flag_bit` )  AS `flag_bit`
            ,IF(inc.id IS NOT NULL, inc.`flag_version`, hst.`flag_version` )  AS `flag_version`
            ,IF(inc.id IS NOT NULL, inc.`created_by`, hst.`created_by` )  AS `created_by`
            ,IF(inc.id IS NOT NULL, inc.`created_time`, hst.`created_time` )  AS `created_time`
            ,IF(inc.id IS NOT NULL, inc.`updated_by`, hst.`updated_by` )  AS `updated_by`
            ,IF(inc.id IS NOT NULL, inc.`updated_time`, hst.`updated_time` )  AS `updated_time`
            ,IF(inc.id IS NOT NULL, inc.`load_time`, hst.`load_time` )  AS `load_time`
            ,IF(inc.id IS NOT NULL, inc.`source_sys_ident`, hst.`source_sys_ident` )  AS `source_sys_ident`
            ,IF(inc.id IS NOT NULL, inc.`source_inst`, hst.`source_inst` )  AS `source_inst`
            ,IF(inc.id IS NOT NULL, inc.`source_eng_tab_name`, hst.`source_eng_tab_name` )  AS `source_eng_tab_name`
            ,IF(inc.id IS NOT NULL, inc.`ds`, hst.`ds` )  AS `ds`

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sas_agt_process_info_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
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