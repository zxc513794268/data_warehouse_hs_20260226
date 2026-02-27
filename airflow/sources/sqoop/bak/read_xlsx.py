import xlrd


def get_xlsx_data(path):
    data = xlrd.open_workbook(path)
    table = data.sheet_by_name('Sheet1')
    keys = table.row_values(0)
    rownum = table.nrows
    colnum = table.ncols
    print(rownum,colnum)
    if rownum <= 1:
        print("总行数小于1，跳过！")
        sys.exit(0)
    else:
        r = []
        j = 1
        for i in range(rownum-1):
            s={}
            values = table.row_values(j)
            for x in range(colnum-1):
                if str(values[1]).strip().lower() == 'mysql':
                    s[keys[x+1]] = str(values[x+1]).strip().lower()
                elif str(values[1]).strip().lower() == 'oracle':
                    s[keys[x+1]] = str(values[x+1]).strip()
            r.append(s)
            j+=1
        return r

def check_xlsx_data(data,filepath):
    ctx = open(filepath, "r").read()
    for i in range(1,len(data)):
        print(data[i])
        print(data[i]["数据库类型"])
        if data[i]["数据库类型"] != 'mysql' or  data[i]["数据库类型"] != 'mysql':
            raise "数据校验异常，数据库类型错误!"
        print(data[i]["数据库连接名"])
        if str(data[i]["数据库连接名"]).endswith('_ro') == False or ctx.find(str(data[i]["数据库连接名"])) == -1:
            raise "数据校验异常，数据库连接名不存在或者错误!"
        print(data[i]["业务系统名"],data[i]["业务表名"])
        if str(data[i]["业务系统名"]) == '' or  str(data[i]["业务表名"]) == '':
            raise "数据校验异常，业务系统名或表名错误!"
        print(data[i]["ODS层库名"],data[i]["ODS层表名"])
        if str(data[i]["ODS层库名"]) == '' or str(data[i]["ODS层表名"]).startswith('ods_') == False or  any(str(data[i]["ODS层表名"]).endswith(s) for s in ['_df','_di']) == False:
            raise "数据校验异常，ODS层表名命名错误!"
        print(data[i]["DWD层库名"],data[i]["DWD层表名"])
        if str(data[i]["DWD层库名"]) == '' or any(str(data[i]["DWD层表名"]).endswith(s) for s in ['_df','_di']) == False:
            raise "数据校验异常，DWD层表名命名错误!"
        print(data[i]["DWD分区字段名"],data[i]["源分区字段名"])
        if str(data[i]["DWD分区字段名"]).endswith('_di') == True and  str(data[i]["源分区字段名"]) == '':
            raise "数据校验异常，分区字段填写错误!"
        print("%s<============>数据校验正常！"%(data[i]))
            
path = '/home/airflow/airflow/sources/tickrs/sqoop/template.xlsx'
cfg = '/home/airflow/airflow/conf/tickrs/feature/db.conf'

result = get_xlsx_data(path)
print(result)
check_xlsx_data(result,cfg)

       
           
       
    
    



