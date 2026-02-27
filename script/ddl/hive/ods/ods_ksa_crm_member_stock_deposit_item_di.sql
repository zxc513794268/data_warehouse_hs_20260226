create external table  sahm_ods.ods_ksa_crm_member_stock_deposit_item_di ( 
`id` bigint COMMENT "" ,
`stock_deposit_id` int COMMENT "股票存入id" ,
`member_id` int COMMENT "用户id" ,
`market` int COMMENT "类型[1:沙股;2:美股]" ,
`stock_code` string COMMENT "股票代码" ,
`stock_name` string COMMENT "股票名称" ,
`quantity` int COMMENT "存入数量" ,
`cost_price` string COMMENT "成本价" ,
`close_price` string COMMENT "转入时的收市价（转入价）" ,
`settle_amount` string COMMENT "交收金额" ,
`vat_amount` string COMMENT "VAT费用" ,
`status` int COMMENT "状态[0已删除，1正常]" ,
`transfer_status` int COMMENT "转股处理状态 0 待处理 1 处理中 2 成功 3 失败" ,
`flag_bit` bigint COMMENT "状态位标识[flag_bit[第1位：是否处理手续费，第2位：是否处理减免金额，第3位:是否处理交收金额，第4位:是否处理股票转入]" ,
`features` string COMMENT "次要字段" ,
`features_version` int COMMENT "features版本" ,
`commission` string COMMENT "手续费" ,
`reduce_commission` string COMMENT "减免手续费" ,
`created_by` string COMMENT "创建人" ,
`created_date` string COMMENT "创建时间" ,
`updated_by` string COMMENT "修改人" ,
`updated_date` string COMMENT "修改时间" ,
`support_part_settlement` bigint COMMENT "是否支持部分交收[0:不支持,1:支持]" ,
`branch` string COMMENT "子仓" ,
`settlement_quantity` int COMMENT "已交收数量" ,
`cancel_quantity` int COMMENT "已取消数量" )
comment '股票存入详情表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_crm_member_stock_deposit_item_di' 