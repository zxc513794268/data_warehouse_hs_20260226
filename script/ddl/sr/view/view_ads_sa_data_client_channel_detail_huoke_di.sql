drop VIEW if exists sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di;
CREATE VIEW sahm_ads.view_ads_sa_data_client_channel_detail_huoke_di
(init_date
, member_id
, account_owner_id
, is_reg
, is_first_reg
, is_open
, is_first_open
, is_sa_open
, is_sa_first_open
, is_us_open
, is_us_first_open
, is_assets
, is_us_assets
, is_sa_assets
, is_first_assets
, is_sa_first_assets
, is_us_first_assets
, assets_balance
, us_assets_balance
, sa_assets_balance
, first_assets_balance
, us_first_assets_balance
, sa_first_assets_balance
, is_deposit
, is_us_deposit
, is_sa_deposit
, is_first_deposit
, is_sa_first_deposit
, is_us_first_deposit
, deposit_balance
, us_deposit_balance
, sa_deposit_balance
, first_deposit_balance
, us_first_deposit_balance
, sa_first_deposit_balance
, is_trans
, is_us_trans
, is_sa_trans
, is_first_trans
, is_us_first_trans
, is_sa_first_trans
, trans_balance
, us_trans_balance
, sa_trans_balance
, first_trans_balance
, us_first_trans_balance
, sa_first_trans_balance
, is_trade
, is_us_trade
, is_sa_trade
, is_first_trade
, is_us_first_trade
, is_sa_first_trade
, trade_balance
, us_trade_balance
, sa_trade_balance
, first_trade_balance
, us_first_trade_balance
, sa_first_trade_balance
, is_pi
, attribution_channel
, reg_channel
, reg_channel_name
, open_channel
, open_channel_name
, sa_open_channel
, sa_open_channel_name
, us_open_channel
, us_open_channel_name
, deposit_channel
, deposit_channel_name
, reg_attribution_channel
, reg_attribution_channel_name
, open_attribution_channel
, open_attribution_channel_name
, sa_open_attribution_channel
, sa_open_attribution_channel_name
, us_open_attribution_channel
, us_open_attribution_channel_name
, deposit_attribution_channel
, deposit_attribution_channel_name
, channel_district
, channel_department
, attribution_channel_name
, parent_id1
, parent_id1_name
, parent_id2
, parent_id2_name
, channel_type)
COMMENT "VIEW" AS
SELECT  a.init_date
       ,a.member_id
       ,b.account_owner_id
       ,a.is_reg
       ,a.is_first_reg
       ,a.is_open
       ,a.is_first_open
       ,a.is_sa_open
       ,a.is_sa_first_open
       ,a.is_us_open
       ,a.is_us_first_open
       ,a.is_assets
       ,a.is_us_assets
       ,a.is_sa_assets
       ,a.is_first_assets
       ,a.is_sa_first_assets
       ,a.is_us_first_assets
       ,a.assets_balance
       ,a.us_assets_balance
       ,a.sa_assets_balance
       ,a.first_assets_balance
       ,a.us_first_assets_balance
       ,a.sa_first_assets_balance
       ,a.is_deposit
       ,a.is_us_deposit
       ,a.is_sa_deposit
       ,a.is_first_deposit
       ,a.is_sa_first_deposit
       ,a.is_us_first_deposit
       ,a.deposit_balance
       ,a.us_deposit_balance
       ,a.sa_deposit_balance
       ,a.first_deposit_balance
       ,a.us_first_deposit_balance
       ,a.sa_first_deposit_balance
       ,a.is_trans
       ,a.is_us_trans
       ,a.is_sa_trans
       ,a.is_first_trans
       ,a.is_us_first_trans
       ,a.is_sa_first_trans
       ,a.trans_balance
       ,a.us_trans_balance
       ,a.sa_trans_balance
       ,a.first_trans_balance
       ,a.us_first_trans_balance
       ,a.sa_first_trans_balance
       ,IFNULL(a.is_trade,0) AS is_trade
       ,IFNULL(a.is_us_trade,0) AS is_us_trade
       ,IFNULL(a.is_sa_trade,0) AS is_sa_trade
       ,IFNULL(a.is_first_trade,0) AS is_first_trade
       ,IFNULL(a.is_us_first_trade,0) AS is_us_first_trade
       ,IFNULL(a.is_sa_first_trade,0) AS is_sa_first_trade
       ,IFNULL(a.trade_balance,0) AS trade_balance
       ,IFNULL(a.us_trade_balance,0) AS us_trade_balance
       ,IFNULL(a.sa_trade_balance,0) AS sa_trade_balance
       ,IFNULL(a.first_trade_balance,0) AS first_trade_balance
       ,IFNULL(a.us_first_trade_balance,0) AS us_first_trade_balance
       ,IFNULL(a.sa_first_trade_balance,0) AS sa_first_trade_balance
       ,a.is_pi
       ,b.attribution_channel
       ,b.reg_channel
       ,b.reg_channel_name
       ,b.open_channel
       ,b.open_channel_name
       ,b.sa_open_channel
       ,b.sa_open_channel_name
       ,b.us_open_channel
       ,b.us_open_channel_name
       ,b.deposit_channel
       ,b.deposit_channel_name
       ,b.reg_attribution_channel
       ,b.reg_attribution_channel_name
       ,b.open_attribution_channel
       ,b.open_attribution_channel_name
       ,b.sa_open_attribution_channel
       ,b.sa_open_attribution_channel_name
       ,b.us_open_attribution_channel
       ,b.us_open_attribution_channel_name
       ,b.deposit_attribution_channel
       ,b.deposit_attribution_channel_name
       ,b.channel_district
       ,b.channel_department
       ,b.attribution_channel_name
       ,b.parent_id1
       ,b.parent_id1_name
       ,b.parent_id2
       ,b.parent_id2_name
       ,b.channel_type
FROM sahm_ads.ads_sa_data_client_channel_detail_huoke_di AS a
LEFT  JOIN sahm_ads.view_ads_sa_data_client_attribution_channel_channel_df AS b
ON a.member_id = b.member_id