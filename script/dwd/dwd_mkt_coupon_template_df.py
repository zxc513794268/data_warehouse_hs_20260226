#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_mkt_coupon_template_df.py
# 程序版本 : V1.00
# Date    : 2025-03-24 14:35:35.296621
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_coupon_coupon_template_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_mkt_coupon_template_df"
    source_table = "sahm_ods.ods_hs_coupon_coupon_template_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            template_name,
            name_i18n,
            desc_source_i18n,
            desc_details_i18n,
            desc_use_i18n,
            type,
            market_type,
            effective_way,
            limit_per_person,
            total,
            total_issued,
            total_remaining,
            total_exchanged,
            lock_version,
            mission_set_id,
            status,
            valid_date_type,
            begin_time,
            end_time,
            valid_days,
            delay_days,
            audit_status,
            audit_by,
            audit_time,
            rejected_reason,
            owner_type,
            remark,
            deleted,
            created_time,
            created_by,
            updated_time,
            updated_by
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_coupon' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'coupon_template' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_hs_coupon_coupon_template_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_mkt_coupon_template_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.template_name, hst.template_name )  AS template_name
            ,IF(inc.id IS NOT NULL, inc.name_i18n, hst.name_i18n )  AS name_i18n
            ,IF(inc.id IS NOT NULL, inc.desc_source_i18n, hst.desc_source_i18n )  AS desc_source_i18n
            ,IF(inc.id IS NOT NULL, inc.desc_details_i18n, hst.desc_details_i18n )  AS desc_details_i18n
            ,IF(inc.id IS NOT NULL, inc.desc_use_i18n, hst.desc_use_i18n )  AS desc_use_i18n
            ,IF(inc.id IS NOT NULL, inc.type, hst.type )  AS type
            ,IF(inc.id IS NOT NULL, inc.market_type, hst.market_type )  AS market_type
            ,IF(inc.id IS NOT NULL, inc.effective_way, hst.effective_way )  AS effective_way
            ,IF(inc.id IS NOT NULL, inc.limit_per_person, hst.limit_per_person )  AS limit_per_person
            ,IF(inc.id IS NOT NULL, inc.total, hst.total )  AS total
            ,IF(inc.id IS NOT NULL, inc.total_issued, hst.total_issued )  AS total_issued
            ,IF(inc.id IS NOT NULL, inc.total_remaining, hst.total_remaining )  AS total_remaining
            ,IF(inc.id IS NOT NULL, inc.total_exchanged, hst.total_exchanged )  AS total_exchanged
            ,IF(inc.id IS NOT NULL, inc.lock_version, hst.lock_version )  AS lock_version
            ,IF(inc.id IS NOT NULL, inc.mission_set_id, hst.mission_set_id )  AS mission_set_id
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.valid_date_type, hst.valid_date_type )  AS valid_date_type
            ,IF(inc.id IS NOT NULL, inc.begin_time, hst.begin_time )  AS begin_time
            ,IF(inc.id IS NOT NULL, inc.end_time, hst.end_time )  AS end_time
            ,IF(inc.id IS NOT NULL, inc.valid_days, hst.valid_days )  AS valid_days
            ,IF(inc.id IS NOT NULL, inc.delay_days, hst.delay_days )  AS delay_days
            ,IF(inc.id IS NOT NULL, inc.audit_status, hst.audit_status )  AS audit_status
            ,IF(inc.id IS NOT NULL, inc.audit_by, hst.audit_by )  AS audit_by
            ,IF(inc.id IS NOT NULL, inc.audit_time, hst.audit_time )  AS audit_time
            ,IF(inc.id IS NOT NULL, inc.rejected_reason, hst.rejected_reason )  AS rejected_reason
            ,IF(inc.id IS NOT NULL, inc.owner_type, hst.owner_type )  AS owner_type
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.deleted, hst.deleted )  AS deleted
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_mkt_coupon_template_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_mkt_coupon_template_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_mkt_coupon_template_df   select * from tmp_sahm_dwd.dwd_mkt_coupon_template_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()