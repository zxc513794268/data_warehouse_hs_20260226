create external table  sahm_dwd.dwd_sas_agt_control_valve_di ( 
`id` int COMMENT "阀值ID" ,
`valve_value` decimal(32,9) COMMENT "" ,
`valve_desc` string COMMENT "描述" ,
`oper_name` string COMMENT "操作员名称" ,
`create_time` string COMMENT "创建时间" ,
`update_time` string COMMENT "修改时间" ,
`flag_bit` bigint COMMENT "次要状态合并字段" ,
`features` string COMMENT "次要状态合并字段" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment '风控阀值配置表'
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_agt_control_valve_di' 