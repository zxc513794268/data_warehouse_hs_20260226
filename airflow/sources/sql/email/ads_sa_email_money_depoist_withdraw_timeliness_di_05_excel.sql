--@author:   lin.geng
--@time:     2025.11.01
--@version:  1.0.0
--@desc:     沙特出入金任务处理时效--表格5-出金驳回原因
--@modify:


-- 出金表 status [0待处理，1处理中，2已处理，3已撤销，4已驳回, 5:已提交,6:已废弃]
WITH date_diff_calc AS (
    SELECT
        t1.id,
        to_date(t1.created_date) as created_date,
        to_date(t1.end_date) as end_date,
        datediff(to_date(nvl(t1.end_date,'{{ ds }}')), to_date(t1.created_date)) as calendar_days,
        case when split(t2.reject_reason,'-')[1] in ('未提供 IBAN 证明','IBAN 与银行不匹配','IBAN 无效或错误','上传图片与IBAN不符','输入的是账号而非IBAN') then 'IBAN相关'
             when split(t2.reject_reason,'-')[1] in ('账户非个人账户','银行账户信息错误','银行方拒绝接收') then '银行账户相关'
             when split(t2.reject_reason,'-')[1] in ('姓名与系统记录不符','未提供账户持有人姓名','附件错误或无效') then '资料不符或缺失'
             when split(t2.reject_reason,'-')[1] in ('平台或银行技术故障','特定币种提现暂停') then '技术或系统问题'
             when split(t2.reject_reason,'-')[1] in ('账户未激活','账户未激活','账户未激活','账户未激活') then '账户未激活'
             when split(t2.reject_reason,'-')[1] in ('账户未激活','账户未激活','账户未激活','账户未激活') then '账户未激活'
             when split(t2.reject_reason,'-')[1] in ('未知') then '未知'
             else '未匹配到'
            end as reject_type,
        t2.reject_reason
    FROM sahm_dwd.dwd_sas_agt_member_money_withdraw_df t1
left join (
        select
            step_code,
            target_type,
            target_id,
            get_json_object(features,'$.rejectArabicRemark') as reject_arabic_remark,
            handle_remark as reject_english_remark,
            case when instr(get_json_object(features,'$.rejectArabicRemark'),'نرجو ارفاق صورة من الايبان')>0 or instr(handle_remark,'attach a copy of the IBAN') >0 then '01-未提供 IBAN 证明'
                 when instr(get_json_object(features,'$.rejectArabicRemark'),'ايبان خاطئ')>0 or instr(handle_remark,'Invalid IBAN') >0 or instr(handle_remark,'Wrong IBAN') >0 then '02-IBAN 与银行不匹配'
                 when instr(get_json_object(features,'$.rejectArabicRemark'),'الايبان يتوافق مع نفس البنك')>0 or instr(handle_remark,'IBAN that matches the same bank') >0 then '03-IBAN 无效或错误'
                 when instr(get_json_object(features,'$.rejectArabicRemark'),'الصورة المرفقة لاتتطابق')>0 or instr(handle_remark,'attached image does not match the existing IBAN') >0 then '04-上传图片与IBAN不符'
                 when instr(get_json_object(features,'$.rejectArabicRemark'),'رقم الايبان وليس رقم الحساب')>0 or instr(handle_remark,'enter the IBAN number not the account number') >0 then '05-输入的是账号而非IBAN'

                 when instr(get_json_object(features,'$.rejectArabicRemark'),'حساب شخصي وليس رقمي')>0 or instr(handle_remark,'personal account') >0 or instr(handle_remark,'not a digital account') >0 then '06-账户非个人账户'
                 when instr(get_json_object(features,'$.rejectArabicRemark'),'حساب خاطئ')>0 or instr(handle_remark,'wrong account') >0 then '07-银行账户信息错误'
                 when instr(get_json_object(features,'$.rejectArabicRemark'),'تم رفضه من قبل البنك')>0 or instr(handle_remark,'rejected by your bank') >0 then '08-银行方拒绝接收'

                 when instr(get_json_object(features,'$.rejectArabicRemark'),'الاسم لا يتطابق مع السجلات')>0 or instr(handle_remark,'name does not match with the system records') >0 then '09-姓名与系统记录不符'
                 when instr(get_json_object(features,'$.rejectArabicRemark'),'اسم صاحب الحساب')>0 or instr(handle_remark,'showing the number and name of the account holder') >0 then '10-未提供账户持有人姓名'
                 when instr(handle_remark,'Wrong attachment') >0 or instr(handle_remark,'unmatch') >0 then '11-附件错误或无效'

                 when instr(get_json_object(features,'$.rejectArabicRemark'),'مشكلة تقنية')>0 or instr(handle_remark,'technical issue') >0 or instr(handle_remark,'System Faild') >0 then '12-平台或银行技术故障'
                 when instr(get_json_object(features,'$.rejectArabicRemark'),'لايمكن التحويل بعملة الدولار')>0 or instr(handle_remark,'Withdrawal is not available in USD currency') >0 then '13-特定币种提现暂停'
                 else '14-未知'
                end as reject_reason
        from sahm_dwd.dwd_sas_agt_process_transfer_info_di
        where 1=1
          and target_type = 100
          and step_code in ('40040102','40040203')
    ) t2
    on t1.id = t2.target_id
    where t1.status = 4
),
date_series AS (
    SELECT
        id,
        reject_type,
        reject_reason,
        created_date,
        end_date,
        calendar_days,
        date_add(to_date(created_date), pos) as calc_date
    FROM date_diff_calc
    LATERAL VIEW posexplode(split(space(calendar_days), ' ')) t AS pos, dummy
),
business_days AS (
    SELECT
        id,
        reject_type,
        cast(split(reject_reason,'-')[0] as int) as reject_reason_order,
        split(reject_reason,'-')[1] as reject_reason,
        created_date,
        end_date,
        calendar_days,
        COUNT(CASE WHEN created_date != calc_date and (dayofweek(calc_date) NOT IN (6, 7) or calc_date = end_date) THEN 1 END) as business_diff_days
    FROM date_series
    GROUP BY id,reject_type,reject_reason,created_date, end_date,calendar_days
)

SELECT
    '出金' as `类型`,
    '{{ ds }}' as `日期`,
    reject_type as `驳回类别`,
    reject_reason as `驳回原因`,
    count(1) as `合计`,
    SUM(CASE WHEN business_diff_days = 0 THEN 1 ELSE 0 END) AS `当天`, --same_day_cnt,
    SUM(CASE WHEN business_diff_days = 1 THEN 1 ELSE 0 END) AS `1天`, --diff_1d_cnt,
    SUM(CASE WHEN business_diff_days = 2 THEN 1 ELSE 0 END) AS `2天`, --diff_2d_cnt,
    SUM(CASE WHEN business_diff_days = 3 THEN 1 ELSE 0 END) AS `3天`, --diff_3d_cnt,
    SUM(CASE WHEN business_diff_days > 3 THEN 1 ELSE 0 END) AS `3天以上合计`,
    SUM(CASE WHEN business_diff_days >= 4 and business_diff_days <= 10 THEN 1 ELSE 0 END) AS `4-10天`,
    SUM(CASE WHEN business_diff_days >= 11 and business_diff_days <= 20 THEN 1 ELSE 0 END) AS `11-20天`,
    SUM(CASE WHEN business_diff_days > 20 THEN 1 ELSE 0 END) AS `20天以上` --diff_gt20d_cnt
FROM business_days
GROUP BY reject_type,reject_reason order by `驳回原因`