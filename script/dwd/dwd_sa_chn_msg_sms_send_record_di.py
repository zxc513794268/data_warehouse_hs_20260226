#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_chn_msg_sms_send_record_di.py
# 程序版本 : V1.00
# Date    : 2024-11-25 15:33:35.287614
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_msg_sms_send_record_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_chn_msg_sms_send_record_di"
    source_table = "sahm_ods.ods_ksa_msg_sms_send_record_di"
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
            source,
            msg_type,
            relate_id,
            member_id,
            country_code,
            mobile,
            content,
            paid_count,
            priority,
            send_type,
            send_status,
            mobile_type,
            is_retry,
            retry_delay,
            retry_count,
            gateway,
            gateway_msg_id,
            gateway_result,
            created_date,
            send_date,
            member_type,
            created_by,
            updated_by,
            updated_date
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_msgcenter' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'sms_send_record' AS source_eng_tab_name
            ,date_format(send_date,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_ksa_msg_sms_send_record_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_chn_msg_sms_send_record_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.source, hst.source )  AS source
            ,IF(inc.id IS NOT NULL, inc.msg_type, hst.msg_type )  AS msg_type
            ,IF(inc.id IS NOT NULL, inc.relate_id, hst.relate_id )  AS relate_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.country_code, hst.country_code )  AS country_code
            ,IF(inc.id IS NOT NULL, inc.mobile, hst.mobile )  AS mobile
            ,IF(inc.id IS NOT NULL, inc.content, hst.content )  AS content
            ,IF(inc.id IS NOT NULL, inc.paid_count, hst.paid_count )  AS paid_count
            ,IF(inc.id IS NOT NULL, inc.priority, hst.priority )  AS priority
            ,IF(inc.id IS NOT NULL, inc.send_type, hst.send_type )  AS send_type
            ,IF(inc.id IS NOT NULL, inc.send_status, hst.send_status )  AS send_status
            ,IF(inc.id IS NOT NULL, inc.mobile_type, hst.mobile_type )  AS mobile_type
            ,IF(inc.id IS NOT NULL, inc.is_retry, hst.is_retry )  AS is_retry
            ,IF(inc.id IS NOT NULL, inc.retry_delay, hst.retry_delay )  AS retry_delay
            ,IF(inc.id IS NOT NULL, inc.retry_count, hst.retry_count )  AS retry_count
            ,IF(inc.id IS NOT NULL, inc.gateway, hst.gateway )  AS gateway
            ,IF(inc.id IS NOT NULL, inc.gateway_msg_id, hst.gateway_msg_id )  AS gateway_msg_id
            ,IF(inc.id IS NOT NULL, inc.gateway_result, hst.gateway_result )  AS gateway_result
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.send_date, hst.send_date )  AS send_date
            ,IF(inc.id IS NOT NULL, inc.member_type, hst.member_type )  AS member_type
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sa_chn_msg_sms_send_record_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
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