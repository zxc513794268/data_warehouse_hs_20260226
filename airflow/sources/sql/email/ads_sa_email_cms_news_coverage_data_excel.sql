SELECT  stock_code AS `股票代码`
       ,COUNT(id)  AS `关联资讯数量`
FROM sahm_ods.ods_hs_cms_cms_stock_news
WHERE released_date >= if(substr('{{ next_ds }}', 9, 2) < '05', date_trunc('month', add_months('{{ next_ds }}', -1)), date_trunc('month', '{{ next_ds }}'))
AND released_date < if(substr('{{ next_ds }}', 9, 2) < '05', date_trunc('month', '{{ next_ds }}'), hours_add('{{ next_ds }}', 16))
AND status = 1 -- 有效数据
GROUP BY  stock_code