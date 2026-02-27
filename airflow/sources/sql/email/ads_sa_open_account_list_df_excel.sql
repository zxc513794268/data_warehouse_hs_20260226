SELECT  sahm_id                                        AS `sahm id`
       ,coalesce(id,'')                                AS `id`
       ,coalesce(id_type,'')                           AS `id type`
       ,coalesce(id_expiry_date,'')                    AS `id expiry date`
       ,coalesce(csd_account_number,'')                AS `csd account number`
       ,coalesce(replace(replace(name_arabic, '- ', ''), '-', ''),'')    AS `name arabic`
       ,coalesce(replace(replace(eng_name, '- ', ''), '-', ''),'')       AS `eng name`
       ,coalesce(account_status,'')                    AS `account status`
       ,coalesce(account_opening_data,'')              AS `account opening data`
       ,coalesce(date_of_birth,'')                     AS `date of birth`
       ,coalesce(investor_type,'')                     AS `investor type(natural person/institution)`
       ,coalesce(nationality,'')                       AS `nationality`
       ,coalesce(gender,'')                            AS `gender`
       ,coalesce(init_risk,'')                         AS `init risk`
       ,coalesce(finally_risk,'')                      AS `finally risk`
       ,coalesce(source_of_income,'')                  AS `source of income`
       ,coalesce(opened_electronically_and_offline,'') AS `opened electronically and offline`
FROM sahm_ads.ads_sa_email_open_account_list_df
ORDER BY sahm_id