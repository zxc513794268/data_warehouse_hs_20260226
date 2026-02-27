create external table  sahm_dwd.dwd_sa_trd_mall_order_df ( 
`id` bigint COMMENT "自增id" ,
`mall_type` int COMMENT "商店类型[1-行情商城]" ,
`member_sub_id` bigint COMMENT "续订Id" ,
`member_id` bigint COMMENT "会员id" ,
`product_category` int COMMENT "商品目录" ,
`pay_order_id` bigint COMMENT "支付订单Id" ,
`transaction_id` string COMMENT "支付交易id" ,
`pay_channel` int COMMENT "支付渠道[1-Apple,2-Google,3-Huawei]" ,
`pay_amount` decimal(32,9) COMMENT "支付数目" ,
`pay_currency` string COMMENT "支付类型[USD,CNY,SAR]" ,
`pay_status` int COMMENT "支付状态[100:待支付,105:待校验,110:支付成功,120:支付失败,130:退款中,140:退款成功,150:退款失败]" ,
`order_status` int COMMENT "订单状态[100:待付款,110:待发货,120:已完成,130:退款中,140:已退款,150:退款失败,-1:已取消]" ,
`order_generate_time` string COMMENT "订单生成时间" ,
`order_pay_time` string COMMENT "订单支付时间" ,
`order_delivery_time` string COMMENT "订单发货时间" ,
`order_refund_time` string COMMENT "订单退款时间" ,
`pay_env` int COMMENT "支付环境[1-沙盒,2-生产]" ,
`vat_rate` decimal(32,9) COMMENT "VAT rate(%)" ,
`features` string COMMENT "json扩展信息" ,
`deleted` int COMMENT "[0:正常,1:删除]" ,
`created_by` string COMMENT "创建人" ,
`updated_by` string COMMENT "更新人" ,
`created_time` string COMMENT "创建时间" ,
`updated_time` string COMMENT "更新时间" ,
`uuid` string COMMENT "AppleV2使用到，与订单关联" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '商城订单表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sa_trd_mall_order_df' 