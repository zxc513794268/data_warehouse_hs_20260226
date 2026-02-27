create external table  sahm_dwd.dwd_sas_pub_bonus_period_detail_df ( 
`id` int COMMENT "ID" ,
`adviser_bonus_id` int COMMENT "套餐id" ,
`bonus_entrust_way_id` int COMMENT "下单配置id" ,
`benchmark_type` int COMMENT "基准类型" ,
`benchmark_amount` decimal(32,9) COMMENT "基准值" ,
`commission_pencent` decimal(32,9) COMMENT "计算比例" ,
`max_rebate` decimal(32,9) COMMENT "最高费用" ,
`min_rebate` decimal(32,9) COMMENT "最低费用" ,
`status` int COMMENT "状态" ,
`flag_bit` int COMMENT "位移标记" ,
`features` string COMMENT "扩展son数据结构" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '返佣套餐分段配置表'
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pub_bonus_period_detail_df' 