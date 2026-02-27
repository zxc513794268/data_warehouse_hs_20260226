#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_stock_ipo_apply_df.py
# 程序版本 : V1.00
# Date    : 2024-08-22 06:58:32.332208
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_ipo_stock_ipo_apply_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_stock_ipo_apply_df"
    source_table = "sahm_ods.ods_ksa_ipo_stock_ipo_apply_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            ipo_id,
            member_id,
            market_type,
            fund_account,
            subscription_type,
            currency,
            subscription_price_type,
            subscription_price,
            subscription_shares,
            sahm_subscription_amount_type,
            sahm_subscription_amount,
            subscription_items,
            subscription_amount,
            subscription_charges_rate,
            subscription_charges,
            vat_percent,
            vat_amount,
            allocated_sahm_chargeable,
            allocated_sahm_fee_refundable,
            allocated_sahm_fee_items,
            allocated_sahm_fee_total,
            sahm_chargeable,
            sahm_fee_refundable,
            sahm_fee_items,
            sahm_fee_total,
            total_subscription_amount,
            total_subscription_shares,
            total_freeze_amount,
            voucher,
            process_step,
            subscription_num,
            lm_ref_num,
            allocated_price,
            allocated_shares,
            allocated_amount,
            allocated_subscription_charges,
            allocated_vat_amount,
            allocated_total_amount,
            status,
            flag_bit,
            abnormal_reason,
            error_message,
            result_message,
            remark,
            features,
            version,
            created_time,
            created_by,
            updated_time,
            updated_by,
            handle_time,
            handle_by
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_ipo' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'stock_ipo_apply' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_ipo_stock_ipo_apply_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_stock_ipo_apply_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.ipo_id, hst.ipo_id )  AS ipo_id
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.market_type, hst.market_type )  AS market_type
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.subscription_type, hst.subscription_type )  AS subscription_type
            ,IF(inc.id IS NOT NULL, inc.currency, hst.currency )  AS currency
            ,IF(inc.id IS NOT NULL, inc.subscription_price_type, hst.subscription_price_type )  AS subscription_price_type
            ,IF(inc.id IS NOT NULL, inc.subscription_price, hst.subscription_price )  AS subscription_price
            ,IF(inc.id IS NOT NULL, inc.subscription_shares, hst.subscription_shares )  AS subscription_shares
            ,IF(inc.id IS NOT NULL, inc.sahm_subscription_amount_type, hst.sahm_subscription_amount_type )  AS sahm_subscription_amount_type
            ,IF(inc.id IS NOT NULL, inc.sahm_subscription_amount, hst.sahm_subscription_amount )  AS sahm_subscription_amount
            ,IF(inc.id IS NOT NULL, inc.subscription_items, hst.subscription_items )  AS subscription_items
            ,IF(inc.id IS NOT NULL, inc.subscription_amount, hst.subscription_amount )  AS subscription_amount
            ,IF(inc.id IS NOT NULL, inc.subscription_charges_rate, hst.subscription_charges_rate )  AS subscription_charges_rate
            ,IF(inc.id IS NOT NULL, inc.subscription_charges, hst.subscription_charges )  AS subscription_charges
            ,IF(inc.id IS NOT NULL, inc.vat_percent, hst.vat_percent )  AS vat_percent
            ,IF(inc.id IS NOT NULL, inc.vat_amount, hst.vat_amount )  AS vat_amount
            ,IF(inc.id IS NOT NULL, inc.allocated_sahm_chargeable, hst.allocated_sahm_chargeable )  AS allocated_sahm_chargeable
            ,IF(inc.id IS NOT NULL, inc.allocated_sahm_fee_refundable, hst.allocated_sahm_fee_refundable )  AS allocated_sahm_fee_refundable
            ,IF(inc.id IS NOT NULL, inc.allocated_sahm_fee_items, hst.allocated_sahm_fee_items )  AS allocated_sahm_fee_items
            ,IF(inc.id IS NOT NULL, inc.allocated_sahm_fee_total, hst.allocated_sahm_fee_total )  AS allocated_sahm_fee_total
            ,IF(inc.id IS NOT NULL, inc.sahm_chargeable, hst.sahm_chargeable )  AS sahm_chargeable
            ,IF(inc.id IS NOT NULL, inc.sahm_fee_refundable, hst.sahm_fee_refundable )  AS sahm_fee_refundable
            ,IF(inc.id IS NOT NULL, inc.sahm_fee_items, hst.sahm_fee_items )  AS sahm_fee_items
            ,IF(inc.id IS NOT NULL, inc.sahm_fee_total, hst.sahm_fee_total )  AS sahm_fee_total
            ,IF(inc.id IS NOT NULL, inc.total_subscription_amount, hst.total_subscription_amount )  AS total_subscription_amount
            ,IF(inc.id IS NOT NULL, inc.total_subscription_shares, hst.total_subscription_shares )  AS total_subscription_shares
            ,IF(inc.id IS NOT NULL, inc.total_freeze_amount, hst.total_freeze_amount )  AS total_freeze_amount
            ,IF(inc.id IS NOT NULL, inc.voucher, hst.voucher )  AS voucher
            ,IF(inc.id IS NOT NULL, inc.process_step, hst.process_step )  AS process_step
            ,IF(inc.id IS NOT NULL, inc.subscription_num, hst.subscription_num )  AS subscription_num
            ,IF(inc.id IS NOT NULL, inc.lm_ref_num, hst.lm_ref_num )  AS lm_ref_num
            ,IF(inc.id IS NOT NULL, inc.allocated_price, hst.allocated_price )  AS allocated_price
            ,IF(inc.id IS NOT NULL, inc.allocated_shares, hst.allocated_shares )  AS allocated_shares
            ,IF(inc.id IS NOT NULL, inc.allocated_amount, hst.allocated_amount )  AS allocated_amount
            ,IF(inc.id IS NOT NULL, inc.allocated_subscription_charges, hst.allocated_subscription_charges )  AS allocated_subscription_charges
            ,IF(inc.id IS NOT NULL, inc.allocated_vat_amount, hst.allocated_vat_amount )  AS allocated_vat_amount
            ,IF(inc.id IS NOT NULL, inc.allocated_total_amount, hst.allocated_total_amount )  AS allocated_total_amount
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.abnormal_reason, hst.abnormal_reason )  AS abnormal_reason
            ,IF(inc.id IS NOT NULL, inc.error_message, hst.error_message )  AS error_message
            ,IF(inc.id IS NOT NULL, inc.result_message, hst.result_message )  AS result_message
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.version, hst.version )  AS version
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.handle_time, hst.handle_time )  AS handle_time
            ,IF(inc.id IS NOT NULL, inc.handle_by, hst.handle_by )  AS handle_by
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_stock_ipo_apply_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_stock_ipo_apply_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_stock_ipo_apply_df   select * from tmp_sahm_dwd.dwd_sas_agt_stock_ipo_apply_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()