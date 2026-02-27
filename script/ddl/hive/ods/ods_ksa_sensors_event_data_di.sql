CREATE EXTERNAL TABLE `ods_ksa_sensors_event_data_di`(
  `json` string)
PARTITIONED BY (
  `ds` string)
ROW FORMAT SERDE
  'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES (
  'field.delim'='\n',
  'serialization.format'='\n')
STORED AS INPUTFORMAT
  'org.apache.hadoop.mapred.TextInputFormat'
OUTPUTFORMAT
  'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION
  's3://sa-hs-onedata-uat/batch/sahm_ods/ods_ksa_sensors_event_data_di'

