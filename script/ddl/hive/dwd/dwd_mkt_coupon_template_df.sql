create external table  sahm_dwd.dwd_mkt_coupon_template_df ( 
`id` bigint COMMENT "记录id 自增" ,
`EXCHANGE_TYPE` string  COMMENT "市场",
`template_name` string COMMENT "卡券模板名称" ,
`name_i18n` string COMMENT "卡券名称（存储i18n表中的code(value=NAME_I18N)）" ,
`desc_source_i18n` string COMMENT "卡券来源说明(存储i18n表中的code(value=descSource))" ,
`desc_details_i18n` string COMMENT "卡券详情说明(存储i18n表中的code(value=DESC_DETAILS_I18N))" ,
`desc_use_i18n` string COMMENT "卡券使用说明(存储i18n表中的code(value=DESC_USE_I18N))" ,
`type` int COMMENT "卡券类型 1:佣金折扣卡 2:行情卡 3: 股票券" ,
`market_type` int COMMENT "市场类型 [0:全部 1:沙股 2:美股 3:港股 4:A股]" ,
`effective_way` int COMMENT "生效方式[0: 手动生效 1:自动生效]" ,
`limit_per_person` int COMMENT "单人最大发放数量[0:无限 大于0限制最多x张]" ,
`total` bigint COMMENT "卡券总发放数量" ,
`total_issued` bigint COMMENT "卡券已发放数量" ,
`total_remaining` bigint COMMENT "卡券剩余发放数量" ,
`total_exchanged` bigint COMMENT "卡券已兑换数量" ,
`lock_version` bigint COMMENT "锁版本号" ,
`mission_set_id` bigint COMMENT "任务集id" ,
`status` int COMMENT "卡券模板状态[0:草稿 1:未启用 2:启用中]" ,
`valid_date_type` int COMMENT "有效时间类型 [1:自定义时间范围 2:自发放之日起自定义多少天]" ,
`begin_time` string COMMENT "自定义时间范围-开始时间" ,
`end_time` string COMMENT "自定义时间范围-结束时间" ,
`valid_days` int COMMENT "自发放之日起自定义天数结束时间" ,
`delay_days` int COMMENT "延时生效天数" ,
`audit_status` int COMMENT "卡券状态[0:审核未通过 1:待审核 2:审核中 3:审核通过]" ,
`audit_by` string COMMENT "审核人" ,
`audit_time` string COMMENT "审核时间" ,
`rejected_reason` string COMMENT "驳回原因" ,
`owner_type` int COMMENT "归属方类型[1-活动系统,2-客服系统]" ,
`remark` string COMMENT "备注" ,
`deleted` int COMMENT "是否删除[0:否 1:是]" ,
`created_time` string COMMENT "创建时间" ,
`created_by` string COMMENT "创建人" ,
`updated_time` string COMMENT "更新时间" ,
`updated_by` string COMMENT "更新人" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '卡券模板表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_mkt_coupon_template_df' 