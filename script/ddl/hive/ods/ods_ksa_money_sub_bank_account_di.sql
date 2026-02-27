create external table  sahm_ods.ods_ksa_money_sub_bank_account_di ( 
`id` int COMMENT "" ,
`member_id` int COMMENT "" ,
`bank_type` string COMMENT "银行类型[ANB:Arab National Bank]" ,
`master_account_no` string COMMENT "主账号，公司账号" ,
`account_name_en` string COMMENT "英文账户名" ,
`account_name` string COMMENT "阿语账户名" ,
`fund_account` string COMMENT "客户资金号" ,
`account_no` string COMMENT "子账户号" ,
`short_account_no` string COMMENT "虚拟子账号的短账号形式,一般为完整账号后15位,可为空" ,
`currency_bit` int COMMENT "子账号币种,[bit0:SAR;bit1:USD]" ,
`status` int COMMENT "状态[0无效，1有效]" ,
`purpose_type` int COMMENT "[1:入金;2:公司行动]" ,
`opened_time` string COMMENT "开通时间" ,
`created_by` string COMMENT "" ,
`created_date` string COMMENT "" ,
`updated_by` string COMMENT "" ,
`updated_date` string COMMENT "" )
comment '子账户记录表'
partitioned by (ds string)
row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
stored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
outputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'
location 'oss://sahm-hs-onedata-prod/batch/sahm_ods/ods_ksa_money_sub_bank_account_di' 