CREATE TABLE if not exists `sahm_ads.ads_sa_data_money_deposit_df` (
  `init_date` varchar(65533) NOT NULL COMMENT "营业日期",
  `first_deposit_account` int(11) NULL COMMENT "首次入金发起人数",
  `first_deposit_suss_account` int(11) NULL COMMENT "首次入金发起成功人数",
  `first_deposit_suss_rate` decimal128(32, 9) NULL COMMENT "首次发起成功率（人数）",
  `deposit_count` int(11) NULL COMMENT "入金发起次数",
  `deposit_account_count` int(11) NULL COMMENT "入金发起人数",
  `deposit_suss_count` int(11) NULL COMMENT "入金发起成功次数",
  `deposit_account_suss_count` int(11) NULL COMMENT "入金发起成功人数",
  `deposit_suss_count_rate` decimal128(32, 9) NULL COMMENT "入金发起成功率（次数）",
  `deposit_suss_account_avg` decimal128(32, 9) NULL COMMENT "入金成功人数人均发起次数",
  `deposit_unsuss_count` int(11) NULL COMMENT "入金发起未成功次数",
  `deposit_account_unsuss_count` int(11) NULL COMMENT "入金发起未成功人数",
  `deposit_unsuss_account_avg` decimal128(32, 9) NULL COMMENT "入金发起未成功人均次数"
) ENGINE=OLAP
PRIMARY KEY(`init_date`)
DISTRIBUTED BY HASH(`init_date`) BUCKETS 8
PROPERTIES (
"replication_num" = "3",
"in_memory" = "false",
"storage_format" = "DEFAULT",
"enable_persistent_index" = "true",
"compression" = "LZ4"
);