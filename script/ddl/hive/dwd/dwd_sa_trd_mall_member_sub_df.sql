create external table  sahm_dwd.dwd_sa_trd_mall_member_sub_df ( 
`id` bigint COMMENT "自增id" ,
`mall_type` int COMMENT "商店类型[1-行情商城]" ,
`original_order_id` bigint COMMENT "原始订单id" ,
`member_id` bigint COMMENT "用户id" ,
`product_id` bigint COMMENT "续订商品Id" ,
`store_type` int COMMENT "商店类型[1-Apple,2-Google,3-Huawei]" ,
`store_product_id` string COMMENT "商店商品ID" ,
`pay_amount` decimal(32,9) COMMENT "支付价格" ,
`pay_currency` string COMMENT "支付币种" ,
`pay_channel` int COMMENT "支付渠道[1-Apple,2-Google,3-Huawei]" ,
`original_transaction_id` string COMMENT "原始交易Id" ,
`last_pay_order_id` bigint COMMENT "最后购买-支付订单Id" ,
`transaction_id` string COMMENT "交易id" ,
`pay_status` int COMMENT "支付状态[100:待支付,105:待校验,110:支付成功,120:支付失败,130:退款中,140:退款成功,150:退款失败]" ,
`last_renew_time` string COMMENT "最后一次续订时间" ,
`last_notification_type` string COMMENT "通知类型" ,
`status` int COMMENT "订阅状态[1-自动续订中,2-取消续订,3-暂停订阅]" ,
`start_time` string COMMENT "订阅开始时间" ,
`expire_time` string COMMENT "订阅截止时间" ,
`next_deduct_time` string COMMENT "下次扣款时间" ,
`grace_expire_time` string COMMENT "宽限期到期时间" ,
`features` string COMMENT "json扩展信息" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户订阅列表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_trd_mall_member_sub_df' 