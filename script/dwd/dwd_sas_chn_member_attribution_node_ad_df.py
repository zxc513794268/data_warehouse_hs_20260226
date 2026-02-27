#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_chn_member_attribution_node_ad_df.py
# 程序版本 : V1.00
# Date    : 2025-10-31 05:49:33.126160
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_userinfo_member_attribution_node_ad_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df"
    source_table = "sahm_ods.ods_ksa_userinfo_member_attribution_node_ad_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            member_id,
            node_type,
            channel_id,
            ad_event,
            ad_partner,
            ad_agency,
            ad_campaign_id,
            ad_network_account_id,
            ad_set_id,
            appsflyer_id,
            details,
            deleted,
            created_by,
            created_time,
            updated_by,
            updated_time
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cps' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_attribution_node_ad' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_userinfo_member_attribution_node_ad_di  as t1
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.node_type, hst.node_type )  AS node_type
            ,IF(inc.id IS NOT NULL, inc.channel_id, hst.channel_id )  AS channel_id
            ,IF(inc.id IS NOT NULL, inc.ad_event, hst.ad_event )  AS ad_event
            ,IF(inc.id IS NOT NULL, inc.ad_partner, hst.ad_partner )  AS ad_partner
            ,IF(inc.id IS NOT NULL, inc.ad_agency, hst.ad_agency )  AS ad_agency
            ,IF(inc.id IS NOT NULL, inc.ad_campaign_id, hst.ad_campaign_id )  AS ad_campaign_id
            ,IF(inc.id IS NOT NULL, inc.ad_network_account_id, hst.ad_network_account_id )  AS ad_network_account_id
            ,IF(inc.id IS NOT NULL, inc.ad_set_id, hst.ad_set_id )  AS ad_set_id
            ,IF(inc.id IS NOT NULL, inc.appsflyer_id, hst.appsflyer_id )  AS appsflyer_id
            ,IF(inc.id IS NOT NULL, inc.details, hst.details )  AS details
            ,IF(inc.id IS NOT NULL, inc.deleted, hst.deleted )  AS deleted
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df   select * from tmp_sahm_dwd.dwd_sas_chn_member_attribution_node_ad_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()