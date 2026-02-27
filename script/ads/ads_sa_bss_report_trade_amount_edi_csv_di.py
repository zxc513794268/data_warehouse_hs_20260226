import csv
import os
import sys

from pyspark.sql import SparkSession


class FtpInfo:
    def __init__(self, host, username, password, dir):
        self.host = host
        self.username = username
        self.password = password
        self.dir = dir

    def __str__(self):
        return f"host={self.host},username={self.username},password={self.password},dir={self.dir}"


def to_csv(str_date, result, field_names, filepath):
    print("开始生成csv文件：%s" % filepath)
    first_dict = {}
    first_row = f"Date:{str_date} - {str_date}"
    for idx, field in enumerate(field_names):
        if idx == 0:
            first_dict[field] = first_row
        else:
            first_dict[field] = ''
    with open(filepath, 'w', newline='') as f:
        writer = csv.DictWriter(f, field_names)
        writer.writerow(first_dict)
        writer.writeheader()
        for row in result:
            writer.writerow(row.asDict())
        print("生成csv文件完成：%s" % filepath)


def upload_to_ftp(filepath, ftp_info: FtpInfo):
    print("开始上传文件到ftp：%s" % filepath)
    upload_cmd = f"curl -T {filepath} -u {ftp_info.username}:{ftp_info.password} 'ftp://{ftp_info.host}/{ftp_info.dir}/'"
    print(upload_cmd)
    cmd_result = os.system(upload_cmd)
    if cmd_result != 0:
        raise Exception(f"上传文件到ftp失败，cmd_result={cmd_result}")
    print("上传文件到ftp完成：%s" % filepath)


def get_params():
    params_str = str(sys.argv[1])
    params = params_str.split(',')
    params_dict = {}
    for k in params:
        params_dict[k.split('=')[0]] = k.split('=')[1]
    print(params_dict)
    return params_dict


def main():
    params_dict = get_params()
    hadoop_user = params_dict['hadoop_user']
    edi_ftp_host = params_dict['edi_ftp_host']
    edi_ftp_username = params_dict['edi_ftp_username']
    edi_ftp_password = params_dict['edi_ftp_password']
    edi_ftp_dir = params_dict['edi_ftp_dir']
    ftp_info = FtpInfo(edi_ftp_host, edi_ftp_username, edi_ftp_password, edi_ftp_dir)
    execution_date = params_dict['execution_date']
    spark = SparkSession.builder.appName(f'ads_sa_bss_report_trade_amount_edi_csv_di_{execution_date}').enableHiveSupport().getOrCreate()
    str_date = execution_date.replace('-', '')
    csv_dir = f"/home/emr-user/ShareFile/edi"
    if not os.path.exists(csv_dir):
        print("创建目录 %s" % csv_dir)
        os.makedirs(csv_dir)

    # 自定义多个文件的生成配置
    queries = [
        {
            "filepath": f"{csv_dir}/2001_{str_date}2008DFSAR.csv",
            "sql_condition": "instr(narrative, 'US') = 0"
        },
        {
            "filepath": f"{csv_dir}/2001_{str_date}2008DFUSDS.csv",
            "sql_condition": "instr(narrative, 'US') > 0 and instr(narrative, 'OPTION') = 0"
        },
        {
            "filepath": f"{csv_dir}/2001_{str_date}2008DFUSDO.csv",
            "sql_condition": "instr(narrative, 'US') > 0 and instr(narrative, 'OPTION') > 0"
        }
    ]

    for query_config in queries:

        filepath = query_config['filepath']
        sql_condition = query_config['sql_condition']
        print("filepath:%s" % filepath)
        sql = f'''select
                  client_id         as `Client Code`
                 ,fund_account       as `Fund Account`
                 ,english_name        as `Client Name`
                 ,account_type       as `Type`
                 ,adviser_account    as `A.E.`
                 ,report_date       as `Inst.Date.`
                 ,bank_name          as `Bank Name`
                 ,bank_account       as `Bank Account`
                 ,trade_date         as `Value Date`
                 ,business_type      as `Business Type`
                 ,ccy                as `CCY`
                 ,ref_no             as `Ref`
                 ,cast(amount as decimal(22, 2))             as `Amount`
                 ,d_w                as `D/W`
                 ,bizcode            as `BizCode`
                 ,narrative          as `Narrative`
                 ,input_person       as `Input Person`
                from  sahm_ads.ads_sa_bss_report_trade_amount_edi_di
                where ds='{execution_date}'
                and {sql_condition}
            '''
        print("执行sql：%s" % sql)
        result = spark.sql(sql).collect()
        print("查询结果条数：%d" % len(result))
        if len(result) == 0:
            print("查询结果为空，不生成文件")
            continue
        # 获取字段名称
        field_names = result[0].asDict().keys()
        # 转csv
        to_csv(str_date, result, field_names, filepath)
        is_edi_upload = int(params_dict['is_edi_upload'])
        print("is_edi_upload:%s" % is_edi_upload)
        if is_edi_upload == 1:
            upload_to_ftp(filepath, ftp_info)


if __name__ == '__main__':
    main()
