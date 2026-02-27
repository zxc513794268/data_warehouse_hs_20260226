#!/usr/bin/python
# -*- coding: utf-8 -*-

# *************************************************************************************************
# 程序名称 : dws_sas_ast_client_margin_contract_fee_di 脚本
# 程序版本 : V1.00
# 功能描述 : dws层开发脚本
# 执行命令 : 
# 参数描述 : 入参时间格式 yyyy-MM-dd
#  
# 数据来源#
# 
# dws资金流水表
# 目标表
#**************************************************************************************************
#CREATE EXTERNAL TABLE `sahm_dws.dws_sas_ast_client_margin_contract_fee_di`(
#  `margin_contract_id` string COMMENT '合约id', 
#  `client_id` string COMMENT '客户id', 
#  `member_id` string COMMENT '用户id', 
#  `fund_account` string COMMENT '资金账号', 
#  `margin_type` int COMMENT '融资类型', 
#  `margin_status` int COMMENT '融资状态', 
#  `money_type` int COMMENT '币种', 
#  `margin_trade_limit` decimal(32,9) COMMENT '融资交易额度', 
#  `exempt_commission_flag` int COMMENT '免佣标记 仅佣金', 
#  `pay_type` int COMMENT '付款方式 ', 
#  `fee_amount` decimal(32,9) COMMENT '费用', 
#  `vat_fee_amount` decimal(32,9) COMMENT 'vat费用', 
#  `stock_margin_amount` decimal(32,9) COMMENT '股票融资额度', 
#  `cash_margin_amount` decimal(32,9) COMMENT '现金融资额度', 
#  `margin_start_date` string COMMENT '合约开始日期', 
#  `margin_end_date` string COMMENT '合约结束日期', 
#  `margin_rescind_date` string COMMENT '合约解除日期', 
#  `next_deduct_fee_date` string COMMENT '下个扣费日', 
#  `fee_paid` decimal(32,9) COMMENT '费用累计已付', 
#  `vat_fee_paid` decimal(32,9) COMMENT 'vat累计已付', 
#  `total_accrual_amount` decimal(32,9) COMMENT '总计提金额', 
#  `margin_contract_feelog_id` string COMMENT 'margin_contract_feelog_id', 
#  `used_days` int COMMENT '使用天数', 
#  `charging_days` int COMMENT '计费天数', 
#  `charge_time` string COMMENT '扣款时间', 
#  `charge_status` string COMMENT '扣款状态', 
#  `deduct_fee_date` string COMMENT '扣费时间', 
#  `created_by` string COMMENT '创建人', 
#  `updated_by` string COMMENT '更新人', 
#  `created_time` timestamp COMMENT '创建时间', 
#  `updated_time` timestamp COMMENT '更新时间')
#	COMMENT '沙特融资及费用详情'
#	PARTITIONED BY ( 
#	  `ds` string)
#	ROW FORMAT SERDE 
#	  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe' 
#	STORED AS INPUTFORMAT 
#	  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat' 
#	OUTPUTFORMAT 
#	  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
#	LOCATION
#	  's3a://sa-hs-onedata-uat/batch/sahm_dws/dws_sas_ast_client_margin_contract_fee_di'

from pyspark.sql import SparkSession
import sys
import datetime

def main():
    last_date = str(sys.argv[1])
    dwd = "sahm_dwd"
    dws = "sahm_dws"
    dim = "sahm_dim"
    #source_table = 'ods.ods_core_customer_base_info_df'
    target_table = 'dws_sas_ast_client_margin_contract_fee_di'  
    t_margin_contract = 'dwd_sas_agt_margin_contract_di'  #这个全量备份  这个需要每天清算后备份
    t_margin_contract_fee_log = 'dwd_sas_agt_margin_contract_fee_log_di'    #需要清算完备份  
    t_dwd_customer_fund_account = 'dwd_sas_acc_customer_fund_account_df'
    t_money_account_balance_log = 'dwd_sas_trd_money_account_balance_log_di'
    t_dim_trade_date = 'dim_sa_pub_trade_date_df'
 
  
    with SparkSession.builder.appName(target_table).enableHiveSupport().getOrCreate() as spark:
        spark.sql("set hive.exec.dynamic.partition.mode = nonstrict")
        spark.sql("set hive.exec.dynamic.partition = true")
        
        #获取当前日期是否是港股交易日
        # us_rate = spark.read.table("dim.dim_settle_exchange_rate")\
        #     .where(f"balance_log_date = '{last_date}' and exchange_rate_type = 2 and origin_money_type = 'USD' and dest_money_type = 'HKD' and calculate_method = 0 and dest_money_type = 'HKD'")\
        #     .select("rate").rdd.max()[0]
        last_last_date = spark.sql(f"select max(trade_date) as trade_date from {dim}.{t_dim_trade_date} where trade_date < '{last_date}' ").collect()[0].trade_date
			
        tmp_margin_contract_fee = f"""
				    select distinct oa.id as margin_contract_id,
                           oa.account_owner_id,
                           oa.client_id,
						   oc.member_id,
                           oa.fund_account,
                     	   oa.margin_type,   -- 融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3
                     	   oa.margin_status,  -- 合约状态 1. 开启（已审核待生效）2. 正常 3. 已冻结4. 待关闭（已审核待生效）5. 已关闭  6. 已过期
                     	   oa.money_type,
                     	   oa.margin_trade_limit,  -- 融资交易额度
                           oa.exempt_commission_flag,  --  免佣标记 仅佣金
                           oa.pay_type,  --  付款方式  1,Monthly Payment 月付  2,Due Payment合约到期付款
                           oa.fee_amount,  -- 费用
                           oa.vat_fee_amount,  --  vat费用
                           oa.stock_margin_amount,    --  股票融资额度
                           oa.cash_margin_amount,  -- 现金融资额度
                           oa.margin_start_date,        -- 合约开始日期
                           oa.margin_end_date,   --  合约结束日期
                           oa.margin_rescind_date,  --  合约解除日期
                           oa.next_deduct_fee_date,    -- 下个扣费日
                           oa.fee_paid,   -- 费用累计已付
                           oa.vat_fee_paid,   --  vat累计已付
                           oa.total_accrual_amount,
                           ob.id as margin_contract_feelog_id,
                     	   ob.used_days,  -- 使用天数
                           ob.charging_days,  -- 	计费天数
                           -- ob.fee_amount,	-- 	费用
                           -- ob.vat_fee_amount,	-- vat费用
                           ob.charge_time,   -- 	扣款时间
                           ob.charge_status,	--  扣款状态
                           ob.deduct_fee_date,	  --  扣费时间
                           'system' as created_by,
                           'system' as updated_by,
                           current_timestamp() as created_time,
                           current_timestamp() as updated_time,
						   '{last_date}' as ds
					  from 
                     (
                     select id,
                            account_owner_id,
                            substr(account_owner_id,2,8) as client_id,
                            base_money_account_id as fund_account,
                     	    margin_type,   -- 融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3
                     	    margin_status,  -- 融资状态 正常、履约中 ACTIVE(1),关闭(未解约) RESCIND_APPLY(2),关闭(解约成功) RESCIND_SUCCESS(3),冻结 FROZEN(4),过期OVERDUE(5)
                     	    money_type,
                     	    margin_trade_limit,  -- '融资交易额度'
                            exempt_commission_flag,  --  '免佣标记 仅佣金'
                            pay_type,  --  '付款方式'
                            fee_amount,  -- '费用'
                            vat_fee_amount,  --  'vat费用',
                            stock_margin_amount,    --  '股票融资额度'
                            cash_margin_amount,  -- '现金融资额度'
                            margin_start_date,        -- '合约开始日期'
                            margin_end_date,   --  '合约结束日期'
                            margin_rescind_date,  --  '合约解除日期'
                            next_deduct_fee_date,    -- '下个扣费日'
                            fee_paid,   -- '费用累计已付'
                            vat_fee_paid,   --  'vat累计已付'
                            total_accrual_amount   --  '总计提金额'
                       from {dwd}.{t_margin_contract}
                       where ds = '{last_date}'
                         -- and delete_flag <> 1
                     )oa
                     left join 
                     (select a.id,
                             a.margin_contract_id,
                             a.used_days,  -- 使用天数
                             a.charging_days,  -- 	计费天数
                             a.fee_amount,	-- 	费用
                             a.vat_fee_amount,	-- vat费用
                             a.charge_time,   -- 	扣款时间
                             a.charge_status,	--  扣款状态   
                             a.pay_type,	    -- 付款方式
                             a.deduct_fee_date,	  --  扣费时间
                             b.ADD_AMOUNT,
                             b.BALANCE_LOG_DATE
                       from 
                        (select distinct 
                               id,
                               margin_contract_id,
                               used_days,  -- 使用天数
                               charging_days,  -- 	计费天数
                               fee_amount,	-- 	费用
                               vat_fee_amount,	-- vat费用
                               charge_time,   -- 	扣款时间
                               charge_status,	--  扣款状态   
                               pay_type,	    -- 付款方式
                               deduct_fee_date	  --  扣费时间
                         from {dwd}.{t_margin_contract_fee_log} a 
                        where 1=1 
                          -- and ds = '{last_date}'
                         )a 
                       inner join (
                         SELECT ID,ACCOUNT_OWNER_ID,MONEY_ACCOUNT_BALANCE_ID,MONEY_TYPE,TRANSFER_BIZ_TYPE,FROM_SOURCE_ID, FEATURES, 
                                get_json_object(FEATURES,'$.fromSourceId') as fromSourceId,
                                get_json_object(FEATURES,'$.marginContractId') as marginContractId,
                                CREATE_TIME_UTC, UPDATE_TIME_UTC, TRADE_DATE, ADD_AMOUNT, OCCUR_TIME,BALANCE_LOG_DATE,OTHER_BIZ_CODE, BIZ_DESC, BASE_MONEY_ACCOUNT_ID
                           FROM {dwd}.{t_money_account_balance_log}
                          WHERE TRANSFER_BIZ_TYPE  = 501 
                            -- AND ACCOUNT_OWNER_ID  = 410008409
                            and ds = '{last_date}'
                         )b on a.margin_contract_id = b.marginContractId and a.id = b.fromSourceId
                      )ob on oa.id = ob.margin_contract_id
					  left join
                       (
                        select member_id,                                                                            
                               '' as client_id,                                                                            
                               bss_account                                                                           
                          from {dwd}.{t_dwd_customer_fund_account}
                         where 1=1 -- status='1'                                         
                         group by  member_id,
                                   bss_account
                       )oc on oa.account_owner_id = oc.bss_account
                      ;
        """
        insert_dws_margin_contract_fee = f"""
        select distinct oa.margin_contract_id,
                oa.account_owner_id,
                oa.client_id,
				oa.member_id,
                oa.fund_account,
                oa.margin_type,   -- 融资类型 FREE_MARGIN = 1;MURABAHA_MARGIN = 2; FREE_MARGIN_TRADING = 3
                oa.margin_status,  -- 合约状态 1. 开启（已审核待生效）2. 正常 3. 已冻结4. 待关闭（已审核待生效）5. 已关闭  6. 已过期
                oa.money_type,
                oa.margin_trade_limit,  -- 融资交易额度
                oa.exempt_commission_flag,  --  免佣标记 仅佣金
                oa.pay_type,  --  付款方式  1,Monthly Payment 月付  2,Due Payment合约到期付款
                oa.fee_amount,  -- 费用
                oa.vat_fee_amount,  --  vat费用
                oa.stock_margin_amount,    --  股票融资额度
                oa.cash_margin_amount,  -- 现金融资额度
                oa.margin_start_date,        -- 合约开始日期
                oa.margin_end_date,   --  合约结束日期
                oa.margin_rescind_date,  --  合约解除日期
                oa.next_deduct_fee_date,    -- 下个扣费日
                oa.fee_paid,   -- 费用累计已付
                oa.vat_fee_paid,   --  vat累计已付
                oa.total_accrual_amount,
                nvl(oa.margin_contract_feelog_id,ob.margin_contract_feelog_id) as margin_contract_feelog_id,
                nvl(oa.used_days,ob.used_days) as used_days,  -- 使用天数
                nvl(oa.charging_days,ob.charging_days) as charging_days,  -- 	计费天数
                nvl(oa.charge_time,ob.charge_time) as charge_time,   -- 	扣款时间
                nvl(oa.charge_status,ob.charge_status) as charge_status,	--  扣款状态
                nvl(oa.deduct_fee_date,ob.deduct_fee_date) as deduct_fee_date,	  --  扣费时间
                'system' as created_by,
                'system' as updated_by,
                current_timestamp() as created_time,
                current_timestamp() as updated_time,
				'{last_date}' as ds
          from tmp_margin_contract_fee oa 
          left join {dws}.{target_table} ob on oa.margin_contract_id = ob. margin_contract_id and ob.ds = '{last_last_date}' and oa.margin_contract_feelog_id = ob.margin_contract_feelog_id 
        """
        
        #spark.sql(tmp_client_fundjour_inf).createOrReplaceTempView("tmp_client_fundjour_inf")
        #spark.sql(tmp_asset_money_balance_pat).createOrReplaceTempView("tmp_asset_money_balance_pat")
        spark.sql(tmp_margin_contract_fee).createOrReplaceTempView("tmp_margin_contract_fee")
        spark.sql(f"insert overwrite table {dws}.{target_table} partition(ds)"
                  + "\n"
                  + insert_dws_margin_contract_fee)

if __name__ == '__main__':
    main()