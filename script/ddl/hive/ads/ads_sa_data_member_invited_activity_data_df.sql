CREATE EXTERNAL TABLE `sahm_ads`.`ads_sa_data_member_invited_activity_data_df`(
     init_date              STRING        COMMENT  '数据日期'
    ,member_id              STRING        COMMENT  '受邀用户id'
    ,inviter_member_id      STRING        COMMENT  '邀请人用户ID'
    ,source_type            STRING        COMMENT  '来源类型[1:链接邀请码,2:手填邀请码,3:顺延邀请关系]'
    ,invited_node           STRING        COMMENT  '受邀节点[1:注册,2:开户,3:转入资产]'
    ,inviter_code           STRING        COMMENT  '邀请人的码'
    ,source                 INT           COMMENT  '数据来源'
    ,invited_reg_date       STRING        COMMENT  '邀请注册日期'
    ,created_by             STRING        COMMENT  '创建人'
    ,updated_by             STRING        COMMENT  '更新人'
    ,created_time           STRING        COMMENT  '创建时间'
    ,updated_time           STRING        COMMENT  '更新时间'
)
ROW FORMAT SERDE
'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';