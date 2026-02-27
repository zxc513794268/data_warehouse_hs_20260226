create external table  sahm_dwd.dwd_sa_mkt_coupon_exchange_record_df ( 
`id` bigint COMMENT "记录id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`member_id` bigint COMMENT "用户id" ,
`member_coupon_id` bigint COMMENT "用户卡券id" ,
`market_type` int COMMENT "市场类型 [1:沙股 2:美股]" ,
`coupon_type` int COMMENT "权益类型[1:股票 2:现金]" ,
`gift_quantity` decimal(32,9) COMMENT "卡券中礼品数量" ,
`cost_price` decimal(32,9) COMMENT "礼品成本价" ,
`currency` string COMMENT "币种类型[SAR:沙特里亚尔, USD:美元]" ,
`status` int COMMENT "处理状态[0:待处理 1:处理中 2:处理成功 3: 处理失败]" ,
`handled_time` string COMMENT "处理时间" ,
`arrival_time` string COMMENT "到账时间" ,
`failed_reason` string COMMENT "失败原因" ,
`features` string COMMENT "扩展信息" ,
`version` bigint COMMENT "乐观锁版本" ,
`deleted` bigint COMMENT "是否作废[否:0 是:记录id]" ,
`remark` string COMMENT "备注" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '卡券兑换表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_mkt_coupon_exchange_record_df' 