
-- 发票数据-写入正式表
INSERT OVERWRITE TABLE sahm_ads.ads_sa_app_einvoice_client_tax_data_di PARTITION (ds)
SELECT'1'invoice_id
     ,'1'correct_flag
     ,'1'product_type
     ,'1'product_type_cn
     ,'1'fund_account
     ,'1'asset_account_code
     ,'1'client_id
     ,'1'account_owner_id
     ,'1'invoice_date
     ,'1'stock_code
     ,'1'stock_name
     ,'1'product_name
     ,'1'stock_id
     ,'1'money_type
     ,'1'exchange_type
     ,'1'trade_platform
     ,'1'invoice_type
     ,'1'invoice_serial_number
     ,'1'wechat_code
     ,'1'seller_info
     ,'1'vcfc_name
     ,'1'vcfc_address
     ,'1'seller_vat_number
     ,'1'seller_vat_cr
     ,'1'buyer_info
     ,'1'buyer_name
     ,'1'buyer_address_encrypt
     ,'1'buyer_address
     ,'1'buyer_vat_cr
     ,'1'buyer_vat_number
     ,'1'saudi_unit_price_sum
     ,'1'record_count
     ,'1'saudi_unit_price_sum_total
     ,'1'vat_rate
     ,'1'saudi_unit_price_sum_total_vat
     ,'1'saudi_unit_sum_total_and_sum_total_vat
     ,'1'all_saudi_unit_price_sum_total
     ,'1'all_saudi_unit_price_sum_total_vat
     ,'1'all_sum_total_and_all_sum_total_vat
     ,'1'load_data_time
     ,'1'ds
from dual limit 1;

