create external table  sahm_dwd.dwd_sas_agt_member_stock_deposit_item_df ( 
`id` bigint COMMENT "" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`stock_deposit_id` int COMMENT "股票存入id" ,
`member_id` int COMMENT "用户id" ,
`market` int COMMENT "类型[1:沙股;2:美股]" ,
`stock_code` string COMMENT "股票代码" ,
`stock_name` string COMMENT "股票名称" ,
`quantity` decimal(32,9) COMMENT "存入数量" ,
`cost_price` decimal(32,9) COMMENT "成本价" ,
`close_price` decimal(32,9) COMMENT "转入时的收市价（转入价）" ,
`settle_amount` decimal(32,9) COMMENT "交收金额" ,
`vat_amount` decimal(32,9) COMMENT "VAT费用" ,
`status` int COMMENT "状态[0已删除，1正常]" ,
`transfer_status` int COMMENT "转股处理状态 0 待处理 1 处理中 2 成功 3 失败" ,
`flag_bit` bigint COMMENT "状态位标识[flag_bit[第1位：是否处理手续费，第2位：是否处理减免金额，第3位:是否处理交收金额，第4位:是否处理股票转入]" ,
`features` string COMMENT "次要字段" ,
`features_version` int COMMENT "features版本" ,
`commission` decimal(32,9) COMMENT "手续费" ,
`reduce_commission` decimal(32,9) COMMENT "减免手续费" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" ,
`support_part_settlement` bigint COMMENT "是否支持部分交收[0:不支持,1:支持]" ,
`branch` string COMMENT "子仓" ,
`settlement_quantity` decimal(32,9) COMMENT "已交收数量" ,
`cancel_quantity` decimal(32,9) COMMENT "已取消数量" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '股票存入详情表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_agt_member_stock_deposit_item_df' 