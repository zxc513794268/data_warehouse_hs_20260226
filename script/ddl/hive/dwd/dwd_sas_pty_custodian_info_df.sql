create external table  sahm_dwd.dwd_sas_pty_custodian_info_df ( 
`ID` bigint  COMMENT "主键id" ,
`NAME` string  COMMENT "名称" ,
`FULL_NAME` string  COMMENT "全名" ,
`CUSTODIAN_FLAG` int  COMMENT "是否为托管商 0不是 1是" ,
`BANK_FLAG` int  COMMENT "银行标志" ,
`PLEDGE_FLAG` int  COMMENT "pledge flag" ,
`CITY` string  COMMENT "城市" ,
`ADDRESS` string  COMMENT "地址" ,
`TEL` string  COMMENT "电话" ,
`FAX` string  COMMENT "fax联系方式" ,
`FAX_TEL` string  COMMENT "fax tel联系方式" ,
`FAX_TEL_BACK` string  COMMENT "fax tel联系方式" ,
`EMAIL` string  COMMENT "邮箱" ,
`EXTERNAL_NUM` string  COMMENT "子仓外部编号" ,
`CONTENT` string  COMMENT "内容" ,
`CURRENCY` int  COMMENT "币种" ,
`REMARK` string  COMMENT "备注" ,
`STATUS` int  COMMENT "状态" ,
`VERIFY_MD5` string  COMMENT "MD5校验值" ,
`FLAG_BIT` bigint  COMMENT "bit位扩展字段" ,
`FEATURES` string  COMMENT "扩展字段" ,
`CREATE_TIME` string  COMMENT "创建时间" ,
`UPDATE_TIME` string  COMMENT "更新时间" ,
`CODE` string  COMMENT "编码" ,
`FACILITY` decimal(32,9)  COMMENT "facility" 
,`load_time` string COMMENT '加载时间'  
,`source_sys_ident` string COMMENT '源系统简称' 
 ,`source_inst` string COMMENT '源系统名称' 
,`source_eng_tab_name` string COMMENT '源系统表名' )
comment ''
  row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_dwd/dwd_sas_pty_custodian_info_df' 