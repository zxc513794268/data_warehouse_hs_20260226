#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_trd_mall_order_df.py
# 程序版本 : V1.00
# Date    : 2024-06-25 14:34:38.973396
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_mall_mall_order_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_trd_mall_order_df"
    source_table = "sahm_ods.ods_hs_mall_mall_order_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            mall_type,
            member_sub_id,
            member_id,
            product_category,
            pay_order_id,
            transaction_id,
            pay_channel,
            pay_amount,
            pay_currency,
            pay_status,
            order_status,
            order_generate_time,
            order_pay_time,
            order_delivery_time,
            order_refund_time,
            pay_env,
            vat_rate,
            features,
            deleted,
            created_by,
            updated_by,
            created_time,
            updated_time,
            uuid
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_mall' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'mall_order' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_hs_mall_mall_order_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sa_trd_mall_order_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.mall_type, hst.mall_type )  AS mall_type
            ,IF(inc.id IS NOT NULL, inc.member_sub_id, hst.member_sub_id )  AS member_sub_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.product_category, hst.product_category )  AS product_category
            ,IF(inc.id IS NOT NULL, inc.pay_order_id, hst.pay_order_id )  AS pay_order_id
            ,IF(inc.id IS NOT NULL, inc.transaction_id, hst.transaction_id )  AS transaction_id
            ,IF(inc.id IS NOT NULL, inc.pay_channel, hst.pay_channel )  AS pay_channel
            ,IF(inc.id IS NOT NULL, inc.pay_amount, hst.pay_amount )  AS pay_amount
            ,IF(inc.id IS NOT NULL, inc.pay_currency, hst.pay_currency )  AS pay_currency
            ,IF(inc.id IS NOT NULL, inc.pay_status, hst.pay_status )  AS pay_status
            ,IF(inc.id IS NOT NULL, inc.order_status, hst.order_status )  AS order_status
            ,IF(inc.id IS NOT NULL, inc.order_generate_time, hst.order_generate_time )  AS order_generate_time
            ,IF(inc.id IS NOT NULL, inc.order_pay_time, hst.order_pay_time )  AS order_pay_time
            ,IF(inc.id IS NOT NULL, inc.order_delivery_time, hst.order_delivery_time )  AS order_delivery_time
            ,IF(inc.id IS NOT NULL, inc.order_refund_time, hst.order_refund_time )  AS order_refund_time
            ,IF(inc.id IS NOT NULL, inc.pay_env, hst.pay_env )  AS pay_env
            ,IF(inc.id IS NOT NULL, inc.vat_rate, hst.vat_rate )  AS vat_rate
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.deleted, hst.deleted )  AS deleted
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.uuid, hst.uuid )  AS uuid
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sa_trd_mall_order_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sa_trd_mall_order_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sa_trd_mall_order_df   select * from tmp_sahm_dwd.dwd_sa_trd_mall_order_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()