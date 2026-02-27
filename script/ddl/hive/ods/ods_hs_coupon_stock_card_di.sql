create external table  sahm_ods.ods_hs_coupon_stock_card_di ( 
`id` bigint COMMENT "记录id" ,
`coupon_template_id` bigint COMMENT "卡券模板id" ,
`data_type` string COMMENT "股票类型[美股:20000]" ,
`stock_code` string COMMENT "股票代码 数组" ,
`stock_num` int COMMENT "兑换股票数量" ,
`cap_personal` int COMMENT "单人上限/张" ,
`deleted` int COMMENT "是否删除[0:否 1:是]" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" )
comment '股票卡表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_hs_coupon_stock_card_di' 