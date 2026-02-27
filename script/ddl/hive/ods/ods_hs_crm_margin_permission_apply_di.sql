create external table  sahm_ods.ods_hs_crm_margin_permission_apply_di ( 
`id` bigint COMMENT "" ,
`member_id` bigint COMMENT "客户id" ,
`bss_account` string COMMENT "BSS客户号" ,
`fund_account` string COMMENT "资金号" ,
`opt_type` int COMMENT "[1:申请;2:退订]" ,
`margin_type` int COMMENT "[0:undefinaed;1:FREE MARGIN;2:Murabaha Margin;3:Free Margin Trading;]" ,
`stock_margin_amount` string COMMENT "股票抵押金额" ,
`cash_margin_amount` string COMMENT "现金融资金额" ,
`min_margin_amount` string COMMENT "融资区间-最小融资额度" ,
`max_margin_amount` string COMMENT "融资区间-最大融资额度" ,
`margin_apply_amount` string COMMENT "申请额度" ,
`fee_amount` string COMMENT "费用金额" ,
`vat_pay_method` int COMMENT "[1:Fixed;2:Percent]" ,
`vat_fee_amount` string COMMENT "VAT费用金额" ,
`payment_method` int COMMENT "[0:默认;1:月付;2:到期支付;3:初期预支付]" ,
`apply_date` string COMMENT "申请日期" ,
`unsubscribe_fee_amount` string COMMENT "退订费用" ,
`unsubscribe_date` string COMMENT "退订日期" ,
`cert` string COMMENT "签约文件" ,
`flag_bit` bigint COMMENT "[bit0:免佣标记;]" ,
`flag_version` int COMMENT "falgBit版本号" ,
`features` string COMMENT "features" ,
`features_version` int COMMENT "features版本号" ,
`sign_date` string COMMENT "签约日期" ,
`margin_deadline` string COMMENT "合约截止日期" ,
`audit_by` string COMMENT "审核人" ,
`audit_time` string COMMENT "审核时间" ,
`status` int COMMENT "[0:废弃;1:待处理;2:处理中;3:已完成;4:已驳回;5:已取消;6:填写中]" ,
`created_date` string COMMENT "创建日期" ,
`created_by` string COMMENT "创建人" ,
`updated_date` string COMMENT "更新日期" ,
`updated_by` string COMMENT "更新人" ,
`margin_contract_id` bigint COMMENT "合约id" ,
`remark` string COMMENT "备注" )
comment '沙特开通融资功能'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_ods/ods_hs_crm_margin_permission_apply_di' 