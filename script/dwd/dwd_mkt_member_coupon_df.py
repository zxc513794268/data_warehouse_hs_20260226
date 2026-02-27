#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_mkt_member_coupon_df.py
# 程序版本 : V1.00
# Date    : 2025-10-14 05:34:14.802304
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_coupon_member_coupon_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_mkt_member_coupon_df"
    source_table = "sahm_ods.ods_hs_coupon_member_coupon_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            member_id,
            hs_no,
            coupon_template_id,
            market_type,
            coupon_type,
            effective_way,
            status,
            begin_time,
            end_time,
            activated,
            activated_time,
            delay_days,
            source_type,
            source_id,
            activity_id,
            mission_set_id,
            mission_set_expired,
            exchanged_time,
            credited,
            arrival_time,
            remark,
            exchange_stock_code,
            created_time,
            created_by,
            updated_time,
            updated_by,
            features,
            features_version
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_coupon' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_coupon' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_hs_coupon_member_coupon_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_mkt_member_coupon_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.hs_no, hst.hs_no )  AS hs_no
            ,IF(inc.id IS NOT NULL, inc.coupon_template_id, hst.coupon_template_id )  AS coupon_template_id
            ,IF(inc.id IS NOT NULL, inc.market_type, hst.market_type )  AS market_type
            ,IF(inc.id IS NOT NULL, inc.coupon_type, hst.coupon_type )  AS coupon_type
            ,IF(inc.id IS NOT NULL, inc.effective_way, hst.effective_way )  AS effective_way
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.begin_time, hst.begin_time )  AS begin_time
            ,IF(inc.id IS NOT NULL, inc.end_time, hst.end_time )  AS end_time
            ,IF(inc.id IS NOT NULL, inc.activated, hst.activated )  AS activated
            ,IF(inc.id IS NOT NULL, inc.activated_time, hst.activated_time )  AS activated_time
            ,IF(inc.id IS NOT NULL, inc.delay_days, hst.delay_days )  AS delay_days
            ,IF(inc.id IS NOT NULL, inc.source_type, hst.source_type )  AS source_type
            ,IF(inc.id IS NOT NULL, inc.source_id, hst.source_id )  AS source_id
            ,IF(inc.id IS NOT NULL, inc.activity_id, hst.activity_id )  AS activity_id
            ,IF(inc.id IS NOT NULL, inc.mission_set_id, hst.mission_set_id )  AS mission_set_id
            ,IF(inc.id IS NOT NULL, inc.mission_set_expired, hst.mission_set_expired )  AS mission_set_expired
            ,IF(inc.id IS NOT NULL, inc.exchanged_time, hst.exchanged_time )  AS exchanged_time
            ,IF(inc.id IS NOT NULL, inc.credited, hst.credited )  AS credited
            ,IF(inc.id IS NOT NULL, inc.arrival_time, hst.arrival_time )  AS arrival_time
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.exchange_stock_code, hst.exchange_stock_code )  AS exchange_stock_code
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_mkt_member_coupon_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_mkt_member_coupon_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_mkt_member_coupon_df   select * from tmp_sahm_dwd.dwd_mkt_member_coupon_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()