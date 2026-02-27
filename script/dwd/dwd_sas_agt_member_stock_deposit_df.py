#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sas_agt_member_stock_deposit_df.py
# 程序版本 : V1.00
# Date    : 2024-12-03 13:14:45.901258
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_crm_member_stock_deposit_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sas_agt_member_stock_deposit_df"
    source_table = "sahm_ods.ods_ksa_crm_member_stock_deposit_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end as exchange_type,
            market,
            settlement_type,
            member_id,
            fund_account,
            asset_account,
            counterpart_account,
            counterpart_name,
            counterpart_broker_id,
            counterpart_settlement_code,
            counterpart_broker_name,
            counterpart_broker_contact,
            counterpart_broker_telephone,
            counterpart_broker_email,
            stock_account,
            business_date,
            value_date,
            node_code,
            features,
            features_version,
            status,
            sell_channel,
            sell_client,
            end_time,
            end_by,
            remark,
            created_by,
            created_date,
            updated_by,
            updated_date,
            source,
            source_id,
            settlement_date,
            next_trade_date,
            flag_bit,
            version,
            edaa_status,
            expiration_date
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_stock' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_stock_deposit' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_crm_member_stock_deposit_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sas_agt_member_stock_deposit_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.market, hst.market )  AS market
            ,IF(inc.id IS NOT NULL, inc.settlement_type, hst.settlement_type )  AS settlement_type
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.fund_account, hst.fund_account )  AS fund_account
            ,IF(inc.id IS NOT NULL, inc.asset_account, hst.asset_account )  AS asset_account
            ,IF(inc.id IS NOT NULL, inc.counterpart_account, hst.counterpart_account )  AS counterpart_account
            ,IF(inc.id IS NOT NULL, inc.counterpart_name, hst.counterpart_name )  AS counterpart_name
            ,IF(inc.id IS NOT NULL, inc.counterpart_broker_id, hst.counterpart_broker_id )  AS counterpart_broker_id
            ,IF(inc.id IS NOT NULL, inc.counterpart_settlement_code, hst.counterpart_settlement_code )  AS counterpart_settlement_code
            ,IF(inc.id IS NOT NULL, inc.counterpart_broker_name, hst.counterpart_broker_name )  AS counterpart_broker_name
            ,IF(inc.id IS NOT NULL, inc.counterpart_broker_contact, hst.counterpart_broker_contact )  AS counterpart_broker_contact
            ,IF(inc.id IS NOT NULL, inc.counterpart_broker_telephone, hst.counterpart_broker_telephone )  AS counterpart_broker_telephone
            ,IF(inc.id IS NOT NULL, inc.counterpart_broker_email, hst.counterpart_broker_email )  AS counterpart_broker_email
            ,IF(inc.id IS NOT NULL, inc.stock_account, hst.stock_account )  AS stock_account
            ,IF(inc.id IS NOT NULL, inc.business_date, hst.business_date )  AS business_date
            ,IF(inc.id IS NOT NULL, inc.value_date, hst.value_date )  AS value_date
            ,IF(inc.id IS NOT NULL, inc.node_code, hst.node_code )  AS node_code
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.features_version, hst.features_version )  AS features_version
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.sell_channel, hst.sell_channel )  AS sell_channel
            ,IF(inc.id IS NOT NULL, inc.sell_client, hst.sell_client )  AS sell_client
            ,IF(inc.id IS NOT NULL, inc.end_time, hst.end_time )  AS end_time
            ,IF(inc.id IS NOT NULL, inc.end_by, hst.end_by )  AS end_by
            ,IF(inc.id IS NOT NULL, inc.remark, hst.remark )  AS remark
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.created_date, hst.created_date )  AS created_date
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            ,IF(inc.id IS NOT NULL, inc.updated_date, hst.updated_date )  AS updated_date
            ,IF(inc.id IS NOT NULL, inc.source, hst.source )  AS source
            ,IF(inc.id IS NOT NULL, inc.source_id, hst.source_id )  AS source_id
            ,IF(inc.id IS NOT NULL, inc.settlement_date, hst.settlement_date )  AS settlement_date
            ,IF(inc.id IS NOT NULL, inc.next_trade_date, hst.next_trade_date )  AS next_trade_date
            ,IF(inc.id IS NOT NULL, inc.flag_bit, hst.flag_bit )  AS flag_bit
            ,IF(inc.id IS NOT NULL, inc.version, hst.version )  AS version
            ,IF(inc.id IS NOT NULL, inc.edaa_status, hst.edaa_status )  AS edaa_status
            ,IF(inc.id IS NOT NULL, inc.expiration_date, hst.expiration_date )  AS expiration_date
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sas_agt_member_stock_deposit_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sas_agt_member_stock_deposit_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sas_agt_member_stock_deposit_df   select * from tmp_sahm_dwd.dwd_sas_agt_member_stock_deposit_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()