-- # *************************************************************************************************
-- # Program Name          : dim_sa_pub_plat_config_fee_di.sql
-- # Program Version       : V1.00
-- # Function Description  :
-- # Business Description  :
-- # Parameter Description :
-- # Execution Frequency   ：DAY
-- # Author                : ouyanglouzhu
-- # Create Date           : 2023-08-23
-- # Data Source           : sahm_dwd.dwd_sas_ast_sys_plat_config_fee_di
-- # Log                   :
-- # **************************************************************************************************
INSERT OVERWRITE TABLE sahm_dim.dim_sa_pub_plat_config_fee_di PARTITION (ds)
SELECT id
     , market
     , fee_name
     , fee_type
     , fee_code
     , fee_name_enum
     , operator_id
     , operator_name
     , login_id
     , status
     , flag_bit
     , features
     , create_time_utc
     , update_time_utc
     , load_time
     , source_sys_ident
     , source_inst
     , source_eng_tab_name
     , ds
FROM sahm_dwd.dwd_sas_ast_sys_plat_config_fee_di
WHERE ds >= '${start_date}'
  AND ds <= '${end_date}';
