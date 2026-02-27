#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_trd_mall_order_item_di.py
# 程序版本 : V1.00
# Date    : 2024-12-19 14:23:38.447880
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_mall_mall_order_item_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_trd_mall_order_item_di"
    source_table = "sahm_ods.ods_hs_mall_mall_order_item_di"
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
            order_id,
            product_id,
            product_category,
            product_type,
            product_num,
            product_unit,
            pay_amount,
            pay_currency,
            product_snapshot,
            created_by,
            updated_by,
            created_time,
            updated_time
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_mall' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'mall_order_item' AS source_eng_tab_name
            ,date_format(created_time,'yyyy-MM-dd') as ds 
        FROM  sahm_ods.ods_hs_mall_mall_order_item_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_trd_mall_order_item_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.order_id, hst.order_id )  AS order_id
            ,IF(inc.id IS NOT NULL, inc.product_id, hst.product_id )  AS product_id
            ,IF(inc.id IS NOT NULL, inc.product_category, hst.product_category )  AS product_category
            ,IF(inc.id IS NOT NULL, inc.product_type, hst.product_type )  AS product_type
            ,IF(inc.id IS NOT NULL, inc.product_num, hst.product_num )  AS product_num
            ,IF(inc.id IS NOT NULL, inc.product_unit, hst.product_unit )  AS product_unit
            ,IF(inc.id IS NOT NULL, inc.pay_amount, hst.pay_amount )  AS pay_amount
            ,IF(inc.id IS NOT NULL, inc.pay_currency, hst.pay_currency )  AS pay_currency
            ,IF(inc.id IS NOT NULL, inc.product_snapshot, hst.product_snapshot )  AS product_snapshot
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sa_trd_mall_order_item_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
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