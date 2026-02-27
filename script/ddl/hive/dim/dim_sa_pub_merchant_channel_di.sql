CREATE EXTERNAL TABLE sahm_dim.dim_sa_pub_merchant_channel_di (
  merchant_id STRING COMMENT '商户id',
  merchant_name STRING COMMENT '商户名称',
  merchant_phone STRING COMMENT '商户手机',
  merchant_email STRING COMMENT '商户邮箱',
  settlement_type_init STRING  COMMENT '商户类型(结算类型) [0:未知,1:系统结算,2:非系统结算]',
  settlement_type STRING  COMMENT '商户类型名称',
  paid_category_init STRING  COMMENT '付费类别:规则变更时更新,结算模式一级分类 [0:未知,1:CPA Fee,2:CPA Level Fee,3:CPS Fee,4:Fixed Fee,5:Service Fee,9:Other Fee]',
  paid_category STRING  COMMENT '付费类别名称',
  paid_mode_init STRING COMMENT '付费模式:规则变更时更新，结算模式二级分类 [0:未知,11:CPA_Asset,12:CPA_AccOpen,13:CPA_Signup,14:CPI,15:CPC,16:CPM,21:CPA_Asset_Level,22:Start-Up + CPA_Asset_Level,23:Guaranteed + CPA_Asset_Level,31:CPS,32:CPS + CPA_Asset,41:Fixed_Post,42:Fixed_Month,43:Fixed_Year,51:Ads Fee,52:ASO Fee,91:Referral]',
  paid_mode STRING COMMENT '付费模式名称',
  kol_inviter_id STRING COMMENT 'KOL 邀请人ID，即商户ID，0-没有邀请人',
  mcn STRING COMMENT 'MCN',
  account_manager STRING COMMENT '商户Owner',
  recalc_type STRING COMMENT '是否复算：是、否',
  media_platform STRING COMMENT '媒体平台：Facebook、X、YouTube、TikTok等',
  promo_path_type STRING COMMENT '推广路径：APP、H5、Package',
  promo_goal_type STRING COMMENT '推广目标：Performance, Branding,空字符串表示无推广目标',
  channel_id STRING COMMENT '渠道id ChannelID',
  create_time TIMESTAMP COMMENT '创建时间',
  update_time TIMESTAMP COMMENT '更新时间'
)
COMMENT '商户信息表'
PARTITIONED BY (
  `ds` STRING
)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'
STORED AS INPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat';