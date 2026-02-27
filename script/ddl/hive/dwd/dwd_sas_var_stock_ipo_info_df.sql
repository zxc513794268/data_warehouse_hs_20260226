create external table  sahm_dwd.dwd_sas_var_stock_ipo_info_df ( 
`id` bigint COMMENT "表ID" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`isin` string COMMENT "新股唯一标识" ,
`market_type` int COMMENT "市场类型" ,
`company_en` string COMMENT "发行公司-英语" ,
`company_ar` string COMMENT "发行公司-阿语" ,
`offer_type` string COMMENT "新股类型" ,
`data_type` string COMMENT "证券类型" ,
`stock_code` string COMMENT "股票代码" ,
`security_name_en` string COMMENT "股票名称-英语" ,
`security_name_ar` string COMMENT "股票名称-阿语" ,
`listing_status` int COMMENT "上市状态[1:待招股,2:招股中,3:待上市,4:已上市,5:取消上市]" ,
`subscription_status` int COMMENT "认购状态[1:待认购,2:认购中,3:暂停认购,4:认购结束]" ,
`currency` string COMMENT "发行货币[SAR,USD]" ,
`issue_price` decimal(32,9) COMMENT "发行价" ,
`subscription_price_type` int COMMENT "招股价类型. 1:固定价格Fixed Price 2:多重价格Multiple Price" ,
`subscription_price` decimal(32,9) COMMENT "招股价" ,
`multi_subscription_price` string COMMENT "多重招股价" ,
`min_subscription` int COMMENT "最小认购数量" ,
`max_subscription` int COMMENT "最大认购数量" ,
`subscription_charges_rate` decimal(32,9) COMMENT "认购手续费率" ,
`vat_percent` decimal(32,9) COMMENT "VAT费用百分比" ,
`multiplier` int COMMENT "乘数" ,
`sahm_chargeable` int COMMENT "SHAM手续费是否收费[0:不收费,1:收费]" ,
`sahm_fee_refundable` int COMMENT "SHAM手续费是否退款[0:不退款,1:退款]" ,
`sahm_fee_items` string COMMENT "SHAM手续费明细" ,
`sahm_fee_total` decimal(32,9) COMMENT "SHAM总手续费" ,
`allocation_date` string COMMENT "分配日" ,
`trade_date` string COMMENT "交易日" ,
`subscription_start_time` string COMMENT "认购开始时间" ,
`subscription_end_time` string COMMENT "认购结束时间" ,
`sahm_subscription_start_time` string COMMENT "SAHM认购开始时间" ,
`sahm_subscription_end_time` string COMMENT "SAHM认购结束时间" ,
`start_sequence` bigint COMMENT "Tadawul FIX开始序列号" ,
`end_sequence` bigint COMMENT "Tadawul FIX结束序列号" ,
`flag_bit` bigint COMMENT "flag_bit二进制位" ,
`remark` string COMMENT "备注" ,
`features` string COMMENT "拓展字段" ,
`version` int COMMENT "版本号" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '新股信息表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_var_stock_ipo_info_df' 