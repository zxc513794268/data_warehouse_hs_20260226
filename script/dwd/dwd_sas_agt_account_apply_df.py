#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_account_apply_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:17:15.283244
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_kh_account_apply_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_account_apply_df"
    source_table = "sahm_ods.ods_ksa_kh_account_apply_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            hs_no,
            open_type,
            source,
            version,
            apply_time,
            opened_time,
            fill_step,
            task_step,
            auto_audit,
            status,
            audit_status,
            rejected_reason,
            sell_client,
            sell_channel,
            register_channel,
            attribution_channel,
            ip,
            cra_edd_init_level,
            cra_edd_finally_level,
            opened_market,
            market_open_result,
            features,
            features_version,
            flag_bit,
            flag_version,
            remark,
            created_by,
            created_time,
            updated_by,
            updated_time,
            iam_status,
            fill_info_version,
            fill_step_record,
            customer_type
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_kh' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'account_apply' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_kh_account_apply_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_account_apply_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.hs_no, hst.hs_no )  AS hs_no
            ,IF(inc.id IS NOT NULL, inc.open_type, hst.open_type )  AS open_type
            ,IF(inc.id IS NOT NULL, inc.source, hst.source )  AS source
            ,IF(inc.id IS NOT NULL, inc.version, hst.version )  AS version
            ,IF(inc.id IS NOT NULL, inc.apply_time, hst.apply_time )  AS apply_time
            ,IF(inc.id IS NOT NULL, inc.opened_time, hst.opened_time )  AS opened_time
            ,IF(inc.id IS NOT NULL, inc.fill_step, hst.fill_step )  AS fill_step
            ,IF(inc.id IS NOT NULL, inc.task_step, hst.task_step )  AS task_step
            ,IF(inc.id IS NOT NULL, inc.auto_audit, hst.auto_audit )  AS auto_audit
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.audit_status, hst.audit_status )  AS audit_status
            ,IF(inc.id IS NOT NULL, inc.rejected_reason, hst.rejected_reason )  AS rejected_reason
            ,IF(inc.id IS NOT NULL, inc.sell_client, hst.sell_client )  AS sell_client
            ,IF(inc.id IS NOT NULL, inc.sell_channel, hst.sell_channel )  AS sell_channel
            ,IF(inc.id IS NOT NULL, inc.register_channel, hst.register_channel )  AS register_channel
            ,IF(inc.id IS NOT NULL, inc.attribution_channel, hst.attribution_channel )  AS attribution_channel
            ,IF(inc.id IS NOT NULL, inc.ip, hst.ip )  AS ip
            ,IF(inc.id IS NOT NULL, inc.cra_edd_init_level, hst.cra_edd_init_level )  AS cra_edd_init_level
            ,IF(inc.id IS NOT NULL, inc.cra_edd_finally_level, hst.cra_edd_finally_level )  AS cra_edd_finally_level
            ,IF(inc.id IS NOT NULL, inc.opened_market, hst.opened_market )  AS opened_market
            ,IF(inc.id IS NOT NULL, inc.market_open_result, hst.market_open_result )  AS market_open_result
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.iam_status, hst.iam_status )  AS iam_status
            ,IF(inc.id IS NOT NULL, inc.fill_info_version, hst.fill_info_version )  AS fill_info_version
            ,IF(inc.id IS NOT NULL, inc.fill_step_record, hst.fill_step_record )  AS fill_step_record
            ,IF(inc.id IS NOT NULL, inc.customer_type, hst.customer_type )  AS customer_type
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_account_apply_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_account_apply_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_account_apply_df   select * from tmp_sahm_dwd.dwd_sas_agt_account_apply_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()