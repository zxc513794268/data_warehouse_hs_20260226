#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_trd_cond_order_df.py
# 程序版本 : V1.00
# Date    : 2025-11-05 06:34:46.868730
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_cond_cond_order_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_trd_cond_order_df"
    source_table = "sahm_ods.ods_hs_cond_cond_order_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            user_id,
            fund_account,
            member_id,
            market_code,
            security_code as stock_code,
            security_name,
            security_name_en,
            security_name_tw,
            security_name_ar,
            security_name_ar_abbr,
            data_type,
            cond_type,
            cond1_type,
            cond1_track_type,
            cond1_value,
            cond1_price_type,
            cond1_price,
            cond2_type,
            cond2_track_type,
            cond2_value,
            cond2_price_type,
            cond2_price,
            cond_and_or,
            buy_or_sell,
            volume,
            high,
            low,
            status,
            start_time,
            end_time,
            create_time,
            last_update_time,
            entrust_no,
            bss_entrust_result,
            order_time,
            order_price,
            order_volume,
            error_code,
            feature,
            operator_no,
            op_remark,
            cond_from,
            profit_loss_id,
            goal_security_code,
            goal_market_code,
            goal_security_name,
            goal_security_name_en,
            goal_security_name_tw,
            goal_security_name_ar,
            goal_security_name_ar_abbr,
            goal_data_type,
            entrust_flag,
            user_ip,
            activation_value,
            cond_channel,
            basic_price_type,
            basic_price,
            relation_id,
            nested_user_order_id,
            order_type,
            call_or_put,
            validity,
            security_name_trade_en,
            goal_security_name_trade_en,
            create_by,
            update_by
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_cond' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'cond_order' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_hs_cond_cond_order_di  as t1
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_trd_cond_order_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.user_id, hst.user_id )  AS user_id
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.market_code, hst.market_code )  AS market_code
            ,IF(inc.id IS NOT NULL, inc.stock_code, hst.stock_code )  AS stock_code
            ,IF(inc.id IS NOT NULL, inc.security_name, hst.security_name )  AS security_name
            ,IF(inc.id IS NOT NULL, inc.security_name_en, hst.security_name_en )  AS security_name_en
            ,IF(inc.id IS NOT NULL, inc.security_name_tw, hst.security_name_tw )  AS security_name_tw
            ,IF(inc.id IS NOT NULL, inc.security_name_ar, hst.security_name_ar )  AS security_name_ar
            ,IF(inc.id IS NOT NULL, inc.security_name_ar_abbr, hst.security_name_ar_abbr )  AS security_name_ar_abbr
            ,IF(inc.id IS NOT NULL, inc.data_type, hst.data_type )  AS data_type
            ,IF(inc.id IS NOT NULL, inc.cond_type, hst.cond_type )  AS cond_type
            ,IF(inc.id IS NOT NULL, inc.cond1_type, hst.cond1_type )  AS cond1_type
            ,IF(inc.id IS NOT NULL, inc.cond1_track_type, hst.cond1_track_type )  AS cond1_track_type
            ,IF(inc.id IS NOT NULL, inc.cond1_value, hst.cond1_value )  AS cond1_value
            ,IF(inc.id IS NOT NULL, inc.cond1_price_type, hst.cond1_price_type )  AS cond1_price_type
            ,IF(inc.id IS NOT NULL, inc.cond1_price, hst.cond1_price )  AS cond1_price
            ,IF(inc.id IS NOT NULL, inc.cond2_type, hst.cond2_type )  AS cond2_type
            ,IF(inc.id IS NOT NULL, inc.cond2_track_type, hst.cond2_track_type )  AS cond2_track_type
            ,IF(inc.id IS NOT NULL, inc.cond2_value, hst.cond2_value )  AS cond2_value
            ,IF(inc.id IS NOT NULL, inc.cond2_price_type, hst.cond2_price_type )  AS cond2_price_type
            ,IF(inc.id IS NOT NULL, inc.cond2_price, hst.cond2_price )  AS cond2_price
            ,IF(inc.id IS NOT NULL, inc.cond_and_or, hst.cond_and_or )  AS cond_and_or
            ,IF(inc.id IS NOT NULL, inc.buy_or_sell, hst.buy_or_sell )  AS buy_or_sell
            ,IF(inc.id IS NOT NULL, inc.volume, hst.volume )  AS volume
            ,IF(inc.id IS NOT NULL, inc.high, hst.high )  AS high
            ,IF(inc.id IS NOT NULL, inc.low, hst.low )  AS low
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.start_time, hst.start_time )  AS start_time
            ,IF(inc.id IS NOT NULL, inc.end_time, hst.end_time )  AS end_time
            ,IF(inc.id IS NOT NULL, inc.create_time, hst.create_time )  AS create_time
            ,IF(inc.id IS NOT NULL, inc.last_update_time, hst.last_update_time )  AS last_update_time
            ,IF(inc.id IS NOT NULL, inc.entrust_no, hst.entrust_no )  AS entrust_no
            ,IF(inc.id IS NOT NULL, inc.bss_entrust_result, hst.bss_entrust_result )  AS bss_entrust_result
            ,IF(inc.id IS NOT NULL, inc.order_time, hst.order_time )  AS order_time
            ,IF(inc.id IS NOT NULL, inc.order_price, hst.order_price )  AS order_price
            ,IF(inc.id IS NOT NULL, inc.order_volume, hst.order_volume )  AS order_volume
            ,IF(inc.id IS NOT NULL, inc.error_code, hst.error_code )  AS error_code
            ,IF(inc.id IS NOT NULL, inc.feature, hst.feature )  AS feature
            ,IF(inc.id IS NOT NULL, inc.operator_no, hst.operator_no )  AS operator_no
            ,IF(inc.id IS NOT NULL, inc.op_remark, hst.op_remark )  AS op_remark
            ,IF(inc.id IS NOT NULL, inc.cond_from, hst.cond_from )  AS cond_from
            ,IF(inc.id IS NOT NULL, inc.profit_loss_id, hst.profit_loss_id )  AS profit_loss_id
            ,IF(inc.id IS NOT NULL, inc.goal_security_code, hst.goal_security_code )  AS goal_security_code
            ,IF(inc.id IS NOT NULL, inc.goal_market_code, hst.goal_market_code )  AS goal_market_code
            ,IF(inc.id IS NOT NULL, inc.goal_security_name, hst.goal_security_name )  AS goal_security_name
            ,IF(inc.id IS NOT NULL, inc.goal_security_name_en, hst.goal_security_name_en )  AS goal_security_name_en
            ,IF(inc.id IS NOT NULL, inc.goal_security_name_tw, hst.goal_security_name_tw )  AS goal_security_name_tw
            ,IF(inc.id IS NOT NULL, inc.goal_security_name_ar, hst.goal_security_name_ar )  AS goal_security_name_ar
            ,IF(inc.id IS NOT NULL, inc.goal_security_name_ar_abbr, hst.goal_security_name_ar_abbr )  AS goal_security_name_ar_abbr
            ,IF(inc.id IS NOT NULL, inc.goal_data_type, hst.goal_data_type )  AS goal_data_type
            ,IF(inc.id IS NOT NULL, inc.entrust_flag, hst.entrust_flag )  AS entrust_flag
            ,IF(inc.id IS NOT NULL, inc.user_ip, hst.user_ip )  AS user_ip
            ,IF(inc.id IS NOT NULL, inc.activation_value, hst.activation_value )  AS activation_value
            ,IF(inc.id IS NOT NULL, inc.cond_channel, hst.cond_channel )  AS cond_channel
            ,IF(inc.id IS NOT NULL, inc.basic_price_type, hst.basic_price_type )  AS basic_price_type
            ,IF(inc.id IS NOT NULL, inc.basic_price, hst.basic_price )  AS basic_price
            ,IF(inc.id IS NOT NULL, inc.relation_id, hst.relation_id )  AS relation_id
            ,IF(inc.id IS NOT NULL, inc.nested_user_order_id, hst.nested_user_order_id )  AS nested_user_order_id
            ,IF(inc.id IS NOT NULL, inc.order_type, hst.order_type )  AS order_type
            ,IF(inc.id IS NOT NULL, inc.call_or_put, hst.call_or_put )  AS call_or_put
            ,IF(inc.id IS NOT NULL, inc.validity, hst.validity )  AS validity
            ,IF(inc.id IS NOT NULL, inc.security_name_trade_en, hst.security_name_trade_en )  AS security_name_trade_en
            ,IF(inc.id IS NOT NULL, inc.goal_security_name_trade_en, hst.goal_security_name_trade_en )  AS goal_security_name_trade_en
            ,IF(inc.id IS NOT NULL, inc.create_by, hst.create_by )  AS create_by
            ,IF(inc.id IS NOT NULL, inc.update_by, hst.update_by )  AS update_by
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_trd_cond_order_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_trd_cond_order_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_trd_cond_order_df   select * from tmp_sahm_dwd.dwd_sas_trd_cond_order_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()