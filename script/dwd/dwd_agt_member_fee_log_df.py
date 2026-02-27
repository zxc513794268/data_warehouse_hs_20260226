#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_agt_member_fee_log_df.py
# 程序版本 : V1.00
# Date    : 2024-05-30 09:18:10.085955
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_hs_crm_member_fee_log_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_agt_member_fee_log_df"
    source_table = "sahm_ods.ods_hs_crm_member_fee_log_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()

    # 创建币种配置表视图
    currency_config_sql = """
    SELECT entry_value as money_type_code, entry_key as currency
    FROM sahm_dwd.dwd_sa_pub_sys_dict_entry_df
    WHERE entry_catalog_code = 11002 AND active = 1
    """
    spark.sql(currency_config_sql).createOrReplaceTempView("currency_config")
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            --COALESCE(c0.currency, fee_type) as fee_currency,
            --case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            
            null as fee_currency,
            case when market_type='P' then 'P' when market_type='S' then 'SA' else market_type end as exchange_type,
            
            batch_no,
            member_id,
            market_type,
            fund_account,
            fee_code,
            fee_type,
            asset_type,
            prev_fee_strategy,
            fee_strategy,
            effective_date,
            expiration_date,
            features,
            features_version,
            status,
            last_changed_count,
            sell_channel,
            sell_client,
            apply_source,
            created_by,
            created_date,
            updated_by,
            update_date,
            flag_bit,
            flag_version
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_crm' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_fee_log' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_hs_crm_member_fee_log_di 
              
         as ods 
 LEFT JOIN currency_config c0 
 ON ods.fee_type = c0.money_type_code 
WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_agt_member_fee_log_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.fee_currency, hst.fee_currency )  AS fee_currency
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.batch_no, hst.batch_no )  AS batch_no
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.market_type, hst.market_type )  AS market_type
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.fee_code, hst.fee_code )  AS fee_code
            ,IF(inc.id IS NOT NULL, inc.fee_type, hst.fee_type )  AS fee_type
            ,IF(inc.id IS NOT NULL, inc.asset_type, hst.asset_type )  AS asset_type
            ,IF(inc.id IS NOT NULL, inc.prev_fee_strategy, hst.prev_fee_strategy )  AS prev_fee_strategy
            ,IF(inc.id IS NOT NULL, inc.fee_strategy, hst.fee_strategy )  AS fee_strategy
            ,IF(inc.id IS NOT NULL, inc.effective_date, hst.effective_date )  AS effective_date
            ,IF(inc.id IS NOT NULL, inc.expiration_date, hst.expiration_date )  AS expiration_date
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.last_changed_count, hst.last_changed_count )  AS last_changed_count
            ,IF(inc.id IS NOT NULL, inc.sell_channel, hst.sell_channel )  AS sell_channel
            ,IF(inc.id IS NOT NULL, inc.sell_client, hst.sell_client )  AS sell_client
            ,IF(inc.id IS NOT NULL, inc.apply_source, hst.apply_source )  AS apply_source
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.update_date, hst.update_date )  AS update_date
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.flag_version, hst.flag_version )  AS flag_version
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_agt_member_fee_log_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_agt_member_fee_log_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_agt_member_fee_log_df   select * from tmp_sahm_dwd.dwd_agt_member_fee_log_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()