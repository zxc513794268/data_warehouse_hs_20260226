#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dwd_sa_ast_holding_cost_log_di.py
# 程序版本 : V1.00
# Date    : 2025-03-13 16:24:43.392842
# 功能描述 : DWD层入库脚本
# 责任人   : @ouyanglouzhu
# 执行命令 : @system
# 参数描述 :
# 依赖表   : ods_ksa_bss_holding_cost_log_di
# 变更日志 :
# **************************************************************************************************
import sys

from pyspark.sql import SparkSession


def main():
    execution_date = str(sys.argv[1])
    db_var = str(sys.argv[2])
    sync_type = str(sys.argv[3])
    target_table = "sahm_dwd.dwd_sa_ast_holding_cost_log_di"
    source_table = "sahm_ods.ods_ksa_bss_holding_cost_log_di"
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
            substr(asset_account_id,2) as fund_account,
            (case when market='1' then 'K' when market='2' then 'P' when market='4' then 'TV' when market='8' then 'SA' else market end) as exchange_type,
            from_source_id,
            from_source_sub_id,
            from_source_type,
            asset_account_id,
            security_code as stock_code,
            transfer_biz_type,
            operate_type,
            add_share,
            price,
            fee,
            bfo_current_share,
            bfo_avg_cost_price,
            bfo_avg_cost_price_with_fee,
            end_current_share,
            end_avg_cost_price,
            end_avg_cost_price_with_fee,
            occur_time,
            order_id,
            status,
            features,
            create_time,
            update_time,
            create_by,
            update_by,
            contract_size,
            market,
            balance_log_date,
            trade_date,
            fix_amount,
            entrust_full_qty,
            last_send_time
        ,CURRENT_TIMESTAMP as load_time
        ,'bss_misc' AS source_sys_ident
        ,'{ods_partition}' AS source_inst
        ,'holding_cost_log' AS source_eng_tab_name
            ,from_unixtime(unix_timestamp(cast(balance_log_date as string),'yyyyMMdd'),'yyyy-MM-dd') as ds 
	FROM  sahm_ods.ods_ksa_bss_holding_cost_log_di 
	      
	WHERE ds='{ods_partition}' 
"""
    # -- 历史数据与增量数据合并
    insert_sql = """
    INSERT OVERWRITE TABLE sahm_dwd.dwd_sa_ast_holding_cost_log_di PARTITION (ds)
    SELECT  IF(inc.id IS NOT NULL, inc.id, hst.id)   AS id
            ,IF(inc.id IS NOT NULL, inc.FUND_ACCOUNT, hst.FUND_ACCOUNT )  AS FUND_ACCOUNT
            ,IF(inc.id IS NOT NULL, inc.EXCHANGE_TYPE, hst.EXCHANGE_TYPE )  AS EXCHANGE_TYPE
            ,IF(inc.id IS NOT NULL, inc.from_source_id, hst.from_source_id )  AS from_source_id
            ,IF(inc.id IS NOT NULL, inc.from_source_sub_id, hst.from_source_sub_id )  AS from_source_sub_id
            ,IF(inc.id IS NOT NULL, inc.from_source_type, hst.from_source_type )  AS from_source_type
            ,IF(inc.id IS NOT NULL, inc.asset_account_id, hst.asset_account_id )  AS asset_account_id
            ,IF(inc.id IS NOT NULL, inc.stock_code, hst.stock_code )  AS stock_code
            ,IF(inc.id IS NOT NULL, inc.transfer_biz_type, hst.transfer_biz_type )  AS transfer_biz_type
            ,IF(inc.id IS NOT NULL, inc.operate_type, hst.operate_type )  AS operate_type
            ,IF(inc.id IS NOT NULL, inc.add_share, hst.add_share )  AS add_share
            ,IF(inc.id IS NOT NULL, inc.price, hst.price )  AS price
            ,IF(inc.id IS NOT NULL, inc.fee, hst.fee )  AS fee
            ,IF(inc.id IS NOT NULL, inc.bfo_current_share, hst.bfo_current_share )  AS bfo_current_share
            ,IF(inc.id IS NOT NULL, inc.bfo_avg_cost_price, hst.bfo_avg_cost_price )  AS bfo_avg_cost_price
            ,IF(inc.id IS NOT NULL, inc.bfo_avg_cost_price_with_fee, hst.bfo_avg_cost_price_with_fee )  AS bfo_avg_cost_price_with_fee
            ,IF(inc.id IS NOT NULL, inc.end_current_share, hst.end_current_share )  AS end_current_share
            ,IF(inc.id IS NOT NULL, inc.end_avg_cost_price, hst.end_avg_cost_price )  AS end_avg_cost_price
            ,IF(inc.id IS NOT NULL, inc.end_avg_cost_price_with_fee, hst.end_avg_cost_price_with_fee )  AS end_avg_cost_price_with_fee
            ,IF(inc.id IS NOT NULL, inc.occur_time, hst.occur_time )  AS occur_time
            ,IF(inc.id IS NOT NULL, inc.order_id, hst.order_id )  AS order_id
            ,IF(inc.id IS NOT NULL, inc.status, hst.status )  AS status
            ,IF(inc.id IS NOT NULL, inc.features, hst.features )  AS features
            ,IF(inc.id IS NOT NULL, inc.create_time, hst.create_time )  AS create_time
            ,IF(inc.id IS NOT NULL, inc.update_time, hst.update_time )  AS update_time
            ,IF(inc.id IS NOT NULL, inc.create_by, hst.create_by )  AS create_by
            ,IF(inc.id IS NOT NULL, inc.update_by, hst.update_by )  AS update_by
            ,IF(inc.id IS NOT NULL, inc.contract_size, hst.contract_size )  AS contract_size
            ,IF(inc.id IS NOT NULL, inc.market, hst.market )  AS market
            ,IF(inc.id IS NOT NULL, inc.balance_log_date, hst.balance_log_date )  AS balance_log_date
            ,IF(inc.id IS NOT NULL, inc.trade_date, hst.trade_date )  AS trade_date
            ,IF(inc.id IS NOT NULL, inc.fix_amount, hst.fix_amount )  AS fix_amount
            ,IF(inc.id IS NOT NULL, inc.entrust_full_qty, hst.entrust_full_qty )  AS entrust_full_qty
            ,IF(inc.id IS NOT NULL, inc.last_send_time, hst.last_send_time )  AS last_send_time
            , `current_timestamp`()  AS load_time
            ,IF(inc.id IS NOT NULL, inc.source_sys_ident, hst.source_sys_ident )  AS source_sys_ident
            ,IF(inc.id IS NOT NULL, inc.source_inst, hst.source_inst )  AS source_inst
            ,IF(inc.id IS NOT NULL, inc.source_eng_tab_name, hst.source_eng_tab_name )  AS source_eng_tab_name
            ,IF(inc.id IS NOT NULL, inc.ds, hst.ds )  AS ds

    FROM (SELECT t1.*
          FROM  sahm_dwd.dwd_sa_ast_holding_cost_log_di t1 join (select ds from tmp_inc group by ds) t2 on t1.ds=t2.ds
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