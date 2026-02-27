#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_member_stock_withdraw_item_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:19:09.607266
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_crm_member_stock_withdraw_item_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_member_stock_withdraw_item_df"
    source_table = "sahm_ods.ods_ksa_crm_member_stock_withdraw_item_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            stock_withdraw_id,
            member_id,
            market,
            stock_code,
            stock_name,
            quantity,
            cost_price,
            close_price,
            commission,
            reduce_commission,
            settle_amount,
            vat_amount,
            flag_bit,
            features,
            features_version,
            status,
            transfer_status,
            created_by,
            created_date,
            updated_by,
            updated_date,
            support_part_settlement,
            branch,
            settlement_quantity,
            cancel_quantity
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_stock' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_stock_withdraw_item' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_crm_member_stock_withdraw_item_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_member_stock_withdraw_item_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.stock_withdraw_id, hst.stock_withdraw_id )  AS stock_withdraw_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.market, hst.market )  AS market
            ,IF(inc.id IS NOT NULL, inc.stock_code, hst.stock_code )  AS stock_code
            ,IF(inc.id IS NOT NULL, inc.stock_name, hst.stock_name )  AS stock_name
            ,IF(inc.id IS NOT NULL, inc.quantity, hst.quantity )  AS quantity
            ,IF(inc.id IS NOT NULL, inc.cost_price, hst.cost_price )  AS cost_price
            ,IF(inc.id IS NOT NULL, inc.close_price, hst.close_price )  AS close_price
            ,IF(inc.id IS NOT NULL, inc.commission, hst.commission )  AS commission
            ,IF(inc.id IS NOT NULL, inc.reduce_commission, hst.reduce_commission )  AS reduce_commission
            ,IF(inc.id IS NOT NULL, inc.settle_amount, hst.settle_amount )  AS settle_amount
            ,IF(inc.id IS NOT NULL, inc.vat_amount, hst.vat_amount )  AS vat_amount
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.transfer_status, hst.transfer_status )  AS transfer_status
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.support_part_settlement, hst.support_part_settlement )  AS support_part_settlement
            ,IF(inc.id IS NOT NULL, inc.branch, hst.branch )  AS branch
            ,IF(inc.id IS NOT NULL, inc.settlement_quantity, hst.settlement_quantity )  AS settlement_quantity
            ,IF(inc.id IS NOT NULL, inc.cancel_quantity, hst.cancel_quantity )  AS cancel_quantity
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_member_stock_withdraw_item_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_member_stock_withdraw_item_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_member_stock_withdraw_item_df   select * from tmp_sahm_dwd.dwd_sas_agt_member_stock_withdraw_item_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()