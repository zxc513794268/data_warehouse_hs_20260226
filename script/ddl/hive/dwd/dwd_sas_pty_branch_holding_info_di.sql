create external table  sahm_dwd.dwd_sas_pty_branch_holding_info_di ( 
`ID` bigint  COMMENT "主键id" ,
`NAME` string  COMMENT "名称" ,
`CUSTODIAN_ID` bigint  COMMENT "托管商id" ,
`CUSTODIAN_NAME` string  COMMENT "托管商名称" ,
`MARGIN_FLAG` int  COMMENT "孖展标志" ,
`MONEY_FLAG` int  COMMENT "钱交付标志" ,
`SECURITY_FLAG` int  COMMENT "股票标识" ,
`CURRENCY` int  COMMENT "币种" ,
`ATTENTION` string  COMMENT "注意事项" ,
`DETAIL` string  COMMENT "详情" ,
`REMARK` string  COMMENT "备注" ,
`CTM_CUSTODIAN_ID` bigint  COMMENT "配对托管商id" ,
`CTM_BRANCH_ID` bigint  COMMENT "配对子仓id" ,
`STATUS` int  COMMENT "状态" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` bigint  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`CODE` string  COMMENT "编码" ,
`EXTERNAL_NUM` string  COMMENT "子仓外部编号" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
 partitioned by (ds string) 
 row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oci://sahm-hs-onedata-prod@ax3kxp5i6fok/batch/sahm_dwd/dwd_sas_pty_branch_holding_info_di' 