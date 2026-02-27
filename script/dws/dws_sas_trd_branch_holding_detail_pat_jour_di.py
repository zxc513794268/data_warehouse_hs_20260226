#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# Program Name          : dws_sas_trd_branch_holding_detail_pat_jour_di.py
# Program Version       : V1.00
# Function Description  : dws_script
# Business Description  :
# Parameter Description :
# Execution Frequency   ：DAY
# Author                : Kaden
# Create Date           : 2023-04-01
# Data Source           : dwd_sas_ast_branch_holding_detail_pat_di,dwd_sas_ast_us_branch_holding_detail_pat_di
# Log                   :
#**************************************************************************************************

from pyspark.sql import SparkSession
import sys
import datetime

def main():
    last_date = str(sys.argv[1])
    target_table = 'sahm_dws.dws_sas_trd_branch_holding_detail_pat_jour_di'
    t_dwd_branch_holding_detail_pat_di = 'sahm_dwd.dwd_sas_ast_all_branch_holding_detail_pat_di'
    t_dwd_us_branch_holding_detail_pat_di = 'sahm_dwd.dwd_sas_ast_us_branch_holding_detail_pat_di'

    with SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate() as spark:
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")

        tmp_branch_holding_detail_pat_jour_inf = f"""
		        select  concat(a.id,a.market) as id,
		                a.ds as init_date,
                        a.client_id,
                        a.fund_account,
                        a.exchange_type,
                        a.currency,
                        a.trade_date,
                        a.from_source_id,
                        a.account_owner_id,
                        a.asset_account_id,
                        a.market,
                        a.stock_id,
                        a.stock_code,
                        a.stock_name,
                        a.custodian_id,
                        a.custodian_name,
                        a.branch_id,
                        a.branch_name,
                        a.register_type,
                        a.settle_quantity,
                        a.settle_t1_quantity,
                        a.settle_t2_quantity,
                        a.settle_tn_quantity,
                        a.settle_overdue_quantity,
                        a.verify_md5,
                        a.flag_bit,
                        a.features,
                        a.create_time_utc,
                        a.update_time_utc,
                        a.money_type,
                        a.balance_log_date,
                        a.load_time,
                        a.source_sys_ident,
                        a.source_inst,
                        a.source_eng_tab_name,
                	    a.ds as ds
                from {t_dwd_branch_holding_detail_pat_di} a
				where 1=1
				and a.market = 8
                and a.ds = '{last_date}'
				union all
				select  concat(b.id,b.market) as id,
				        b.ds as init_date,
                        b.client_id,
                        b.fund_account,
                        b.exchange_type,
                        b.currency,
                        b.trade_date,
                        b.from_source_id,
                        b.account_owner_id,
                        b.asset_account_id,
                        b.market,
                        b.stock_id,
                        b.stock_code,
                        b.stock_name,
                        b.custodian_id,
                        b.custodian_name,
                        b.branch_id,
                        b.branch_name,
                        b.register_type,
                        b.settle_quantity,
                        b.settle_t1_quantity,
                        b.settle_t2_quantity,
                        b.settle_tn_quantity,
                        b.settle_overdue_quantity,
                        b.verify_md5,
                        b.flag_bit,
                        b.features,
                        b.create_time_utc,
                        b.update_time_utc,
                        b.money_type,
                        b.balance_log_date,
                        b.load_time,
                        b.source_sys_ident,
                        b.source_inst,
                        b.source_eng_tab_name,
                	    b.ds as ds
                  from {t_dwd_us_branch_holding_detail_pat_di} b
				  where 1=1
				  and b.market = 2
                  and b.ds = '{last_date}'
        """

        spark.sql(f"insert overwrite table {target_table} partition(ds)"
                  + "\n"
                  + tmp_branch_holding_detail_pat_jour_inf)

if __name__ == '__main__':
    main()