-- 依赖表
-- # sahm_dim.dim_sa_pub_trade_date_df
-- # sahm_dwd.dwd_sas_trd_trade_rectify_msg_di
-- # sahm_dwd.dwd_sas_acc_base_money_account_di


DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_last_trade_date_tmp001;
CREATE TABLE tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_last_trade_date_tmp001 STORED AS PARQUET AS
SELECT trade_date
     , last_trade_date
FROM (SELECT trade_date, LAG(trade_date) OVER ( ORDER BY trade_date) AS last_trade_date
      FROM sahm_dim.dim_sa_pub_trade_date_df
      WHERE sa_trade_status = 1) t1
WHERE trade_date >= '${start_date}'
  AND trade_date <= '${end_date}';


DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_redo_user_tmp001;
CREATE TABLE tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_redo_user_tmp001 STORED AS PARQUET AS
SELECT asset_account_id
     , account_source
     , msg_status
     , entrust_id
     , dt.last_trade_date AS balance_log_date
     , dt.last_trade_date AS ds
FROM (SELECT from_asset_account_id   AS asset_account_id
           , '原单'                  AS account_source
           , status                  AS msg_status
           , from_success_entrust_id AS entrust_id --原单成交ID
           , balance_log_date
      FROM sahm_dwd.dwd_sas_trd_trade_rectify_msg_di
      WHERE ds >= '${start_date}'
        AND ds <= '${end_date}'
        AND STATUS = 9
      UNION ALL
      SELECT to_asset_account_id   AS asset_account_id
           , '改单后'              AS account_source
           , STATUS                AS msg_status
           , to_success_entrust_id AS entrust_id --改后单成交ID
           , balance_log_date
      FROM sahm_dwd.dwd_sas_trd_trade_rectify_msg_di
      WHERE ds >= '${start_date}'
        AND ds <= '${end_date}'
        AND STATUS = 9
        AND to_asset_account_id IS NOT NULL
        AND from_asset_account_id != to_asset_account_id) t1
         LEFT JOIN tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_last_trade_date_tmp001 dt
                   ON t1.balance_log_date = dt.trade_date;

-- 通过资金号关联出客户号
DROP TABLE IF EXISTS tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_add_bss_tmp002;
CREATE TABLE tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_add_bss_tmp002 STORED AS PARQUET AS
SELECT asset_account_id              --资产号
     , fix.account_source
     , fix.msg_status
     , fix.entrust_id
     , bs.client_id                  --客户账号
     , bs.account_owner_id AS bss_id --恒生客户账号
     , fix.balance_log_date
     , fix.ds
FROM tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_redo_user_tmp001 fix
         JOIN (SELECT *
               FROM sahm_dwd.dwd_sas_acc_base_money_account_di
               WHERE ds IN (SELECT last_trade_date FROM tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_last_trade_date_tmp001)) bs
              ON SUBSTR(fix.asset_account_id, 2) = bs.id
                  AND fix.ds = bs.ds;


-- 写入正式表
INSERT OVERWRITE TABLE sahm_dim.dim_sa_app_einvoice_user_redo_di PARTITION (ds)
SELECT asset_account_id
     , account_source
     , msg_status
     , entrust_id
     , client_id
     , bss_id
     , balance_log_date
     , ds
FROM tmp_sahm_dim.dim_sa_app_einvoice_user_redo_di_prj_add_bss_tmp002;