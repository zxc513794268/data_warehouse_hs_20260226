create external table  sahm_dwd.dwd_mkt_member_coupon_df ( 
`id` bigint COMMENT "记录id" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`member_id` bigint COMMENT "member_id[hs_core member表记录id]" ,
`hs_no` string COMMENT "用户账号[hs_core member表hs_no]" ,
`coupon_template_id` bigint COMMENT "卡券id [coupon_template表记录id]" ,
`market_type` int COMMENT "市场类型 [0:全部市场 1:港股 2:美股 3:A股 4:沙股]" ,
`coupon_type` int COMMENT "卡券类型 [1:佣金折扣卡 2:行情卡 3: 股票卡](coupon_template表 type)" ,
`effective_way` int COMMENT "生效方式[0: 手动生效 1:自动生效]" ,
`status` int COMMENT "使用状态 [0:作废 1:未兑换 2:兑换中 3:已兑换 4:已失效]" ,
`begin_time` string COMMENT "用户卡券有效期-开始时间" ,
`end_time` string COMMENT "用户卡券有效期-结束时间" ,
`activated` int COMMENT "用户卡券是否激活" ,
`activated_time` string COMMENT "用户卡券激活时间" ,
`delay_days` int COMMENT "延迟生效天数" ,
`source_type` int COMMENT "来源类型 [0:活动系统发放 1:活动人工补发]" ,
`source_id` bigint COMMENT "来源id业务方调用必传各自业务id" ,
`activity_id` bigint COMMENT "活动id" ,
`mission_set_id` bigint COMMENT "任务集id" ,
`mission_set_expired` int COMMENT "任务集是否失效" ,
`exchanged_time` string COMMENT "兑换时间" ,
`credited` int COMMENT "兑换是否已到账[0:否 1:是]" ,
`arrival_time` string COMMENT "到账时间" ,
`remark` string COMMENT "备注[后台使用作废功能一定要有备注]" ,
`exchange_stock_code` string COMMENT "兑换股票代码 (冗余字段)" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" ,
`features` string COMMENT "扩展信息" ,
`features_version` bigint COMMENT "扩展字段版本" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '用户卡券表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_mkt_member_coupon_df' 