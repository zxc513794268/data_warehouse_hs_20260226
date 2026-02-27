import csv
import os
import sys

import pymysql
from pyspark.sql import SparkSession


class FtpInfo:
    def __init__(self, host, username, password, dir):
        self.host = host
        self.username = username
        self.password = password
        self.dir = dir

    def __str__(self):
        return f"host={self.host},username={self.username},password={self.password},dir={self.dir}"


def get_params():
    params_str = str(sys.argv[1])
    params = params_str.split(',')
    params_dict = {}
    for k in params:
        params_dict[k.split('=')[0]] = k.split('=')[1]
    print(params_dict)
    return params_dict


# 转csv
def to_csv(str_date, filepath, field_names, rows):
    print("开始生成csv文件：%s" % filepath)
    first_date = f"Date:{str_date} - {str_date}"
    first_row = []
    for idx, field in enumerate(field_names):
        if idx == 0:
            first_row.append(first_date)
        else:
            first_row.append('')

    with open(filepath, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(first_row)
        writer.writerow(field_names)
        writer.writerows(rows)
    print("生成csv文件完成：%s" % filepath)


def execute_sql(sql, params_dict):
    print("开始执行sql")
    # 连接starrocks
    # 建立连接
    conn = pymysql.connect(host=params_dict['sr_host'], port=int(params_dict['sr_port']), user=params_dict['sr_user'],
                           password=params_dict['sr_password'])

    # 创建游标
    cursor = conn.cursor()

    # 执行SQL查询
    cursor.execute(sql)

    # 获取查询结果
    rows = cursor.fetchall()
    # 获取字段名称
    field_names = [i[0] for i in cursor.description]
    # 关闭游标和连接
    cursor.close()
    conn.close()
    print("查询结果条数：%d" % len(rows))
    return rows, field_names


def upload_to_ftp(filepath, ftp_info: FtpInfo):
    print("开始上传文件到ftp：%s" % filepath)
    upload_cmd = f"curl -T {filepath} -u {ftp_info.username}:{ftp_info.password} 'ftp://{ftp_info.host}/{ftp_info.dir}/'"
    print(upload_cmd)
    cmd_result = os.system(upload_cmd)
    if cmd_result != 0:
        raise Exception(f"上传文件到ftp失败，cmd_result={cmd_result}")
    print("上传文件到ftp完成：%s" % filepath)


def main():
    params_dict = get_params()
    edi_ftp_host = params_dict['edi_ftp_host']
    edi_ftp_username = params_dict['edi_ftp_username']
    edi_ftp_password = params_dict['edi_ftp_password']
    edi_ftp_dir = params_dict['edi_ftp_dir']
    ftp_info = FtpInfo(edi_ftp_host, edi_ftp_username, edi_ftp_password, edi_ftp_dir)
    hadoop_user = params_dict['hadoop_user']
    report_date = params_dict['report_date']
    file_dir = params_dict['file_dir']
    file_name = params_dict['file_name']
    spark = SparkSession.builder.appName(
        f"ads_view_account_capital_journal_info_sahm_csv_{params_dict['execution_date']}").enableHiveSupport().getOrCreate()
    csv_dir = file_dir

    sql_extra_condition = ""
    if params_dict['sql_date_condition'] == "actual_increase_date_nodash":
        sql_extra_condition = "and business_type in (597,598,599)"

    if not os.path.exists(csv_dir):
        print("创建目录 %s" % csv_dir)
        os.makedirs(csv_dir)
    filepath = f"{csv_dir}/{file_name}"
    print("filepath: %s" % filepath)
    sql = f'''
SELECT account_owner_id                                                                                            AS `Client Code`
     , fund_account                                                                                                AS `Fund Account`
     , english_name                                                                                                AS `Client Name`
     , CASE
           WHEN org_flag = 3                             THEN 'H'
           WHEN org_flag <> 3 AND account_category = '2' THEN 'M'
           WHEN org_flag <> 3 AND account_category = '1' THEN 'C'
           WHEN org_flag <> 3 AND account_category = '3' THEN 'Comp'
           ELSE account_category END                                                                               AS `Type`
     , '1000'                                                                                                      AS `E.`
     , report_date                                                                                                 AS `Inst.Date.`
     , IFNULL(our_bank_swift_code, 'ANB')                                                                          AS `Bank Name`
     , CASE
           WHEN currency = 'SAR' THEN CONCAT(IFNULL(our_account_code_from_bank, '0191095460370016'), currency)
           WHEN currency = 'USD' THEN CONCAT(IFNULL(our_account_code_from_bank, '6791095460370067'),
                                             currency) END                                                         AS `Bank Account`
     , value_date                                                                                                  AS `Value Date`
     , UPPER(business_code_name_en)                                                                                AS `Business Type`
     , currency                                                                                                    AS `CCY`
     , serial_no                                                                                                   AS `Ref`
     , CASE
           WHEN biz_type = 2 THEN -withdrawal
           WHEN biz_type = 1
                             THEN deposit END                                                                      AS `Amount`
     , CASE
           WHEN biz_type = 1 THEN 'D'
           WHEN biz_type = 2 THEN 'W'
           ELSE biz_type END                                                                                       AS `D/W`
     , CONCAT("'", narrative_code)                                                                                 AS `BizCode`
     , narrative                                                                                                   AS `Narrative`
     , account_executive                                                                                           AS `Input Person`
FROM {params_dict['sr_db_dwd']}.view_account_capital_journal_info_sahm
WHERE report_no = 14
and {params_dict['sql_date_condition']} = {report_date}
{sql_extra_condition}
        '''
    print("执行sql：%s" % sql)
    rows, field_names = execute_sql(sql, params_dict)
    if len(rows) == 0:
        print("查询结果为空，不生成文件")
        sys.exit(0)
    to_csv(report_date, filepath, field_names, rows)
    is_edi_upload = int(params_dict.get('is_edi_upload', 1))
    print("is_edi_upload:%s" % is_edi_upload)
    if is_edi_upload == 1:
        upload_to_ftp(filepath, ftp_info)


if __name__ == '__main__':
    main()
