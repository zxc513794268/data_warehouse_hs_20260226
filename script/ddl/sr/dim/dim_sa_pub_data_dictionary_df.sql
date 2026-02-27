CREATE TABLE `sahm_dim`.`dim_sa_pub_data_dictionary_df` (
  `table_field` varchar(50)  COMMENT '表字段',
  `enume_field_value` varchar(100) COMMENT '枚举子项',
  `module_source` varchar(30) COMMENT '来源：BSS\;CRM\;APP',
  `enume_field` varchar(50) COMMENT '枚举',
  `enume_field_comm` varchar(100) COMMENT '枚举含义',
  `source_db` varchar(100)  COMMENT '来源',
  `source_table` varchar(100) COMMENT '来源表',
  `enume_field_value_en` varchar(100) COMMENT '枚举子项英文标识',
  `enume_field_value_cn` varchar(100) COMMENT '枚举子项中文释义',
  `created_time` datetime COMMENT '创建时间',
  `updated_time` datetime COMMENT '更新时间'
) ENGINE=OLAP
DUPLICATE KEY(`table_field`,`enume_field_value`)
COMMENT "OLAP"
DISTRIBUTED BY HASH(`table_field`) BUCKETS 3
PROPERTIES (
"replication_num" = "3"
, "in_memory" = "false"
, "storage_format" = "DEFAULT"
, "enable_persistent_index" = "false"
, "compression" = "LZ4"
);