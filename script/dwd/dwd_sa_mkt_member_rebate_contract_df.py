#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_mkt_member_rebate_contract_df.py
# 程序版本 : V1.00
# Date    : 2024-12-12 10:08:20.617654
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_coupon_member_rebate_contract_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_mkt_member_rebate_contract_df"
    source_table = "sahm_ods.ods_ksa_coupon_member_rebate_contract_di"
    ods_partition = '1970-01-01' if sync_type == 'init' else execution_date
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    # --  每天增量数据
    inc_sql = f"""
        SELECT
            id,
            case when market_type='1' then 'K' when market_type='2' then 'P' when market_type='4' then 'TV' when market_type='8' then 'SA' else market_type end as exchange_type,
            member_id,
            member_coupon_id,
            market_type,
            security_types,
            currency,
            rebate_ratio,
            max_amount_per_order,
            max_rebate_total,
            rebate_sum,
            contract_start_time,
            contract_end_time,
            status,
            close_type,
            closed_time,
            closed_by,
            features,
            version,
            created_time,
            created_by,
            updated_time,
            updated_by
            ,CURRENT_TIMESTAMP as load_time
            ,'hs_coupon' AS source_sys_ident
            ,'{ods_partition}' AS source_inst
            ,'member_rebate_contract' AS source_eng_tab_name
             
        FROM  sahm_ods.ods_ksa_coupon_member_rebate_contract_di 
              
        WHERE ds='{ods_partition}' 
    """
    # -- 历史数据与增量数据合并
    tmp_sql = """
    create  TABLE tmp_sahm_dwd.dwd_sa_mkt_member_rebate_contract_df stored as parquet as
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.member_id, hst.member_id )  AS member_id
            ,IF(inc.id IS NOT NULL, inc.member_coupon_id, hst.member_coupon_id )  AS member_coupon_id
            ,IF(inc.id IS NOT NULL, inc.market_type, hst.market_type )  AS market_type
            ,IF(inc.id IS NOT NULL, inc.security_types, hst.security_types )  AS security_types
            ,IF(inc.id IS NOT NULL, inc.currency, hst.currency )  AS currency
            ,IF(inc.id IS NOT NULL, inc.rebate_ratio, hst.rebate_ratio )  AS rebate_ratio
            ,IF(inc.id IS NOT NULL, inc.max_amount_per_order, hst.max_amount_per_order )  AS max_amount_per_order
            ,IF(inc.id IS NOT NULL, inc.max_rebate_total, hst.max_rebate_total )  AS max_rebate_total
            ,IF(inc.id IS NOT NULL, inc.rebate_sum, hst.rebate_sum )  AS rebate_sum
            ,IF(inc.id IS NOT NULL, inc.contract_start_time, hst.contract_start_time )  AS contract_start_time
            ,IF(inc.id IS NOT NULL, inc.contract_end_time, hst.contract_end_time )  AS contract_end_time
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.close_type, hst.close_type )  AS close_type
            ,IF(inc.id IS NOT NULL, inc.closed_time, hst.closed_time )  AS closed_time
            ,IF(inc.id IS NOT NULL, inc.closed_by, hst.closed_by )  AS closed_by
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.version, hst.version )  AS version
            ,IF(inc.id IS NOT NULL, inc.created_time, hst.created_time )  AS created_time
            ,IF(inc.id IS NOT NULL, inc.created_by, hst.created_by )  AS created_by
            ,IF(inc.id IS NOT NULL, inc.updated_time, hst.updated_time )  AS updated_time
            ,IF(inc.id IS NOT NULL, inc.updated_by, hst.updated_by )  AS updated_by
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name

    FROM sahm_dwd.dwd_sa_mkt_member_rebate_contract_df hst 
        FULL JOIN tmp_inc inc
                       ON hst.id = inc.id;
    """
    spark = SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate()
    spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
    spark.sql("set hive.exec.dynamic.partition = true")
    spark.sql("set hive.exec.max.dynamic.partitions= 10000")
    print(f'增量数据sql：\n{inc_sql}')
    spark.sql(inc_sql).createOrReplaceTempView("tmp_inc")
    drop_sql = f'drop table if exists tmp_sahm_dwd.dwd_sa_mkt_member_rebate_contract_df'
    print(f'删除临时表的sql\n:{drop_sql}')
    spark.sql(drop_sql)
    print(f'tmp_sql:{tmp_sql}')
    spark.sql(tmp_sql)
    insert_sql = f""" insert overwrite table sahm_dwd.dwd_sa_mkt_member_rebate_contract_df   select * from tmp_sahm_dwd.dwd_sa_mkt_member_rebate_contract_df """
    print(f'写入dwd的sql：\n{insert_sql}')
    spark.sql(insert_sql)


if __name__ == '__main__':
    main()