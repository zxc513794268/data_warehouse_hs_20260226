#! /usr/bin/python3
# _*_coding:utf-8_*_

import os,re
import signal
import configparser
import MySQLdb
from collections import OrderedDict
import pymysql
from DBUtils.PooledDB import PooledDB
import MySQLdb
import time
from random import randint
from datetime import datetime
from decimal import Decimal
import os,sys,re
import codecs
import contextlib
import shutil
import cx_Oracle as cx  
import string
from pyhive import hive
from jinja2 import FileSystemLoader, Template
import datetime
from time import strftime

class SPBase:
    def __init__(self,name,filepath=None):
         self.name = name
         if filepath:
             configpath = filepath
         else:
             root_dir='/home/airflow/airflow/conf/tickrs/feature'
             configpath = os.path.join(root_dir, "db.conf")
         self.cf = configparser.ConfigParser()
         self.cf.read(configpath)
         self.dbtype = ''
         self.__conn_arg = ''
         self.conn = None
         self.query_sql = None
         self.__pool = None

    def get_params(self,param):
        value = self.cf.get(self.name,param)
        return value
        
    def init_cfg(self):
        connect_type = re.match("jdbc:(mysql|oracle):(.*?)", self.get_params("db_uri"))
        self.dbtype = connect_type.group(1)
        print("***************%s*******************"%self.dbtype)
        conn_args= None
        if self.dbtype == 'mysql':     
            match_obj = re.match("jdbc:(mysql|clickhouse)://(.*?):(.*?)/(\w+)?(.*?)", self.get_params("db_uri"))
            conn_args = dict(
                 user=self.get_params("username"),
                 password=self.get_params("password"),
                 host=match_obj.group(2),
                 port=int(match_obj.group(3)),
                 database=match_obj.group(4),
                 charset='utf8',
                 local_infile=True,
                 connect_timeout=5
           )
        elif self.dbtype == 'oracle':
            os.environ['NLS_LANG'] = 'SIMPLIFIED CHINESE_CHINA.UTF8'
            match_obj = re.match("jdbc:oracle:thin:@(.*?):(.*?):(\w+)",self.get_params("db_uri"))
            conn_args = dict(
                user=self.get_params("username"),
                password=self.get_params("password"),
                host=match_obj.group(1),
                port=int(match_obj.group(2)),
                schema=match_obj.group(3)
                #host=self.get_params("db_uri").split('@')[1]
            )
        else:
            raise "error"
        return  conn_args

    def get_conn(self):
        self.__conn_arg = self.init_cfg()
        print(self.__conn_arg)
        if self.dbtype == 'mysql':
            if not self.__pool:
                self.__pool = PooledDB(creator=MySQLdb, mincached=1, maxcached=20, **self.__conn_arg)
            conn = self.__pool.connection()
        elif self.dbtype=='oracle':
            conn = ''
            url='''{}:{}/{}'''.format(self.__conn_arg.get('host'),self.__conn_arg.get('port'),self.__conn_arg.get('schema'))
            conn = cx.connect(self.__conn_arg.get('user'),self.__conn_arg.get('password'),url)
                #self.conn = conn
        return conn

    def  get_colums(self,table):
        self.conn = self.get_conn()
        cur = self.conn.cursor()
        if self.dbtype == 'mysql':
            self.query_sql=f'''select * from  {table} limit 1'''
        elif self.dbtype == 'oracle':
            self.query_sql=f'''select * from  {table} where rownum <2'''
        else:
            raise "error db type "
        num = cur.execute(self.query_sql)
        dataList=[]
        field_dict = OrderedDict()
        field_list = []
        
        for field in cur.description:
            field_list.append(field)
            if self.dbtype == 'mysql':
                if field[1] == 10 or field[1] == 12 or field[1] == 7 or field[1] == 11:
                    field_dict[field[0]] = 'String'
            elif self.dbtype == 'oracle':
                if str(field[1]).find('TIMESTAMP') != -1 or str(field[1]).find('DATETIME') != -1:
                    field_dict[field[0]] = 'String'
            else:
                raise "error db type "
        for k,v in field_dict.items():
            dataList.append('%s=%s'%(k,v))
        colums = ','.join(dataList)
        target_fields = list(map(lambda field: field[0], cur.description))
        return  colums,target_fields,field_list
        
        
                    
    def to_hive_type(self,type,flag=0):
        if re.match(r'varchar|char|text|tinytext|longtext|blo|date|datetime|json|string|timestamp',type,flags=0):
            return 'string'
        elif re.match(r'bigint',type,flags=0):
            return 'bigint'
        elif re.match(r'int|tinyint|smallint',type,flags=0):
            return 'int'
        elif re.match(r'double|float',type,flags=0):
            return 'double'
        elif re.match(r'decimal',type,flags=0):
            if flag == 1:
                return 'decimal(22,8)' 
            return 'string'
        
        else:
            return type
    
    def get_oracle_type(self,types):
        cx_type = str(types[1])
        type = None
        if  cx_type.find('NUMBER') != -1:
            if int(types[5]) == 0:
                type = 'NUMBER('+str(types[4])+')'
            else:
                type = 'NUMBER(P,S)'
        elif cx_type.find('STRING') != -1:
            type = 'STRING'
        elif cx_type.find('TIMESTAMP') != -1: 
            type = 'TIMESTAMP('+str(types[5])+')'
        else:
            type = 'STRING'
            print(cx_type.split('.')[1].replace("'","").lower())
        return type

    def get_oralce_2_hive_datatype_map(self,types):
        type = self.get_oracle_type(types)
        type_map = {"INTEGER": "double",
                    "NUMBER": "double",
                    "NUMBER(10)": "bigint",
                    "NUMBER(11)": "bigint",
                    "NUMBER(12)": "bigint",
                    "NUMBER(13)": "bigint",
                    "NUMBER(14)": "bigint",
                    "NUMBER(15)": "bigint",
                    "NUMBER(16)": "bigint",
                    "NUMBER(17)": "bigint",
                    "NUMBER(18)": "bigint",
                    "NUMBER(20)": "bigint",
                    "NUMBER(5)": "int",
                    "NUMBER(6)": "int",
                    "NUMBER(7)": "int",
                    "NUMBER(8)": "int",
                    "NUMBER(9)": "int",
                    "NUMBER(2)": "int",
                    "NUMBER(3)": "int",
                    "NUMBER(4)": "int",
                    "NUMBER(P,S)": "decimal(22,8)",
                    "NUMBER(1)": "int",
                    "FLOAT": "double", 
                    "DATE": "timestamp",
                    "TIMESTAMP(1)": "string",
                    "TIMESTAMP(2)": "string",
                    "TIMESTAMP(3)": "string",
                    "TIMESTAMP(4)": "string",
                    "TIMESTAMP(5)": "string",
                    "TIMESTAMP(6)": "string",
                    "CHAR": "string",
                    "NCHAR": "string",
                    "NVARCHAR2": "string",
                    "VARCHAR2": "string",
                    "NVARCHAR": "string",
                    "STRING":"string"
                 }
        return type_map[type] if type in type_map else 'string'


    def get_table_comment(self,table):
        self.get_conn()
        cur = self.conn.cursor()
        db_name = table.split('.')[0]
        tb_name = table.split('.')[1]
        sql = '''select TABLE_NAME,TABLE_COMMENT from information_schema.tables where TABLE_SCHEMA = '{}' and TABLE_NAME = '{}' '''.format(db_name,tb_name)
        cur.execute(sql)
        data = cur.fetchall()
        return data[0][1]


    def get_oracle_comment(self,table):
        self.get_conn()
        cur = self.conn.cursor()
        db_name = table.split('.')[0]
        tb_name = table.split('.')[1]
        sql = '''SELECT COLUMN_NAME,COMMENTS FROM all_col_comments where TABLE_NAME='{}' '''.format(tb_name)
        cur.execute(sql)
        results = cur.fetchall()
        jsonData = {}
        if len(results) >=1:
            for i in range(len(results)):
                row = list(results[i])
                #result = {}
                jsonData[results[i][0]]=results[i][1]
#                jsonData.append(result)
        return jsonData


    def get_ods_table(self,table,hive_db,hive_table,ddl_path,s3_path,field):
        ddl_file=ddl_path+'/ddl_'+hive_table+'.sql'
        ddl=''
        ddl+='''create external table if not exists {}.{} ( \n'''.format(hive_db,hive_table)
        cou =1
        dataList= []
        
        if self.dbtype == 'mysql':
            db_name = table.split('.')[0]
            tb_name = table.split('.')[1]
            conn = self.get_conn()
            sql01='''select TABLE_NAME,TABLE_COMMENT from information_schema.tables where TABLE_SCHEMA = '{}' and TABLE_NAME = '{}' '''.format(db_name,tb_name)
            cur = conn.cursor()
            cur.execute(sql01)
            data01 = cur.fetchall()
            comment = data01[0][1]
            sql02 = '''select COLUMN_NAME,DATA_TYPE,COLUMN_COMMENT from information_schema.columns where TABLE_SCHEMA = '{}' and TABLE_NAME = '{}' order by ordinal_position'''.format(db_name,tb_name)
            cur.execute(sql02)
            for rs in cur.fetchall():
                clo_clomun = str(rs[0]).lower()
                clo_type = self.to_hive_type(rs[1])
                clo_comment = '''COMMENT "{}" '''.format(str(rs[2]).replace('\r\n|\r|\n|"',''))
                if cou == 1 :
                    dataList.append('`%s` %s %s'%(clo_clomun,clo_type,clo_comment))
                else:
                    dataList.append('`%s` %s %s'%(clo_clomun,clo_type,clo_comment))
                cou += 1
        elif self.dbtype == 'oracle':
            comment = ''
            comment_json = self.get_oracle_comment(table)
            for item in field:
                clo_clomun = item[0]
                comment1= comment_json[clo_clomun]

                clo_comment = f'''COMMENT "{comment1}" '''
                clo_type = self.get_oralce_2_hive_datatype_map(item)
                if cou == 1 :
                    dataList.append('`%s` string  %s'%(clo_clomun,clo_comment))
                else:
                    dataList.append('`%s` string  %s'%(clo_clomun,clo_comment))
                cou += 1
        colums =',\n'.join(dataList)
        ddl+=colums
        ddl+=''')\ncomment '{}'\npartitioned by (ds string)\nrow format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'\nstored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'\noutputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'\nlocation '{}/{}' '''.format(comment,s3_path,hive_table)
        with open(ddl_file,'w+') as f:
            f.write(ddl)
        print("The DDL  file has been generated：%s"%ddl_file)
        return ddl
        
    def get_dwd_table(self,table,hive_db,hive_table,ddl_path,s3_path,field):
        ddl_file=ddl_path+'/ddl_'+hive_table+'.sql'
        ddl=''
        ddl+='''create external table if not exists {}.{} ( \n'''.format(hive_db,hive_table)
        cou =1
        dataList= []
        
        if self.dbtype == 'mysql':
            db_name = table.split('.')[0]
            tb_name = table.split('.')[1]
            conn = self.get_conn()
            sql01='''select TABLE_NAME,TABLE_COMMENT from information_schema.tables where TABLE_SCHEMA = '{}' and TABLE_NAME = '{}' '''.format(db_name,tb_name)
            cur = conn.cursor()
            cur.execute(sql01)
            data01 = cur.fetchall()
            comment = data01[0][1]
            sql02 = '''select COLUMN_NAME,DATA_TYPE,COLUMN_COMMENT from information_schema.columns where TABLE_SCHEMA = '{}' and TABLE_NAME = '{}' order by ordinal_position'''.format(db_name,tb_name)
            cur.execute(sql02)
            for rs in cur.fetchall():
                clo_clomun = str(rs[0]).lower()
                clo_type = self.to_hive_type(rs[1],flag=1)
                clo_comment = '''COMMENT "{}" '''.format(str(rs[2]).replace('\r\n|\r|\n|"',''))
                if cou == 1 :
                    dataList.append('`%s` %s %s'%(clo_clomun,clo_type,clo_comment))
                else:
                    dataList.append('`%s` %s %s'%(clo_clomun,clo_type,clo_comment))
                cou += 1
        elif self.dbtype == 'oracle':
            comment = ''
            comment_json = self.get_oracle_comment(table)
            for item in field:
                clo_clomun = item[0]
                comment1= comment_json[clo_clomun]

                clo_comment = f'''COMMENT "{comment1}" '''
                clo_type = self.get_oralce_2_hive_datatype_map(item)
                if cou == 1 :
                    dataList.append('`%s` %s  %s'%(clo_clomun,clo_type,clo_comment))
                else:
                    dataList.append('`%s` %s  %s'%(clo_clomun,clo_type,clo_comment))
                cou += 1
        colums =',\n'.join(dataList)
        ddl+=colums
        partition = 'partitioned by (ds string) \n' if hive_table.endswith("_di") else ''
        ddl+='''\n,`load_time` string COMMENT '加载时间'  \n,`source_sys_ident` string COMMENT '源系统简称' \n ,`source_inst` string COMMENT '源系统名称' \n,`source_eng_tab_name` string COMMENT '源系统表名' )\ncomment '{}'\n {} row format serde 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'\nstored as inputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'\noutputformat 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'\nlocation '{}/{}' '''.format(comment,partition,s3_path,hive_table)
        with open(ddl_file,'w+') as f:
            f.write(ddl)
        print("The DDL  file has been generated：%s"%ddl_file)
        return ddl
        

    def check_sql_file(self,path,table,hive_table,target_fields):
        sql_file = path +'/'+hive_table+'.sql'
        sql_path='/home/airflow/airflow/sources/tickrs/sqoop/sql/'+hive_table+'.sql'
        querysql=''
        if os.path.exists(sql_file) == True and os.path.getsize(sql_file) > 0:
            print("Query File already exists,Please delete it after confirming!: %s ",sql_file )
      #      sys.exit()
        print("File not exists,create file: %s"%sql_file )
        with open(sql_file,'w+') as f:
            colums = ",\n    ".join(target_fields[1])
            querysql += "SELECT \n {colums} \n FROM  {table}\n WHERE  {where}\n AND  \$CONDITIONS ".format(colums=colums,table=table,where='1=1')
            f.write(querysql)
            f.close()
        print("The SQL query file has been generated：%s"%sql_file)
        return sql_path


    def check_shell_file(self,path,hive_db,hive_table,colums,sql_file,conn_name):
        template_file = '/home/airflow/airflow/sources/tickrs/sqoop/script/template.sh'
        shell_file = path +'/'+hive_table+'.sh' 
        if os.path.exists(shell_file) == True and os.path.getsize(shell_file) > 0:
            print("Query File already exists,Please delete it after confirming!: %s" %shell_file)
            # sys.exit()
        shutil.copy(template_file,shell_file)
        data=[]
        with open(shell_file,'r',encoding='utf-8') as f:
            for line in f:
                data.append(line)
            data += ['CONNECT_NAME="%s"'%conn_name]
            data += ['HIVE_DB="%s"'%hive_db]
            data += ['HIVE_NAME="%s"'%hive_table]
            data += ['QUERY_FILE="%s"'%sql_file]
            data += ['MAP_COLUMN_JAVA="%s"'%str(colums)]
            print(data)
            data = "\n".join(data)
        with open(shell_file,'w+',encoding='utf-8') as f:
            f.write(data)
            f.write("\nsqoop_import")
            f.close()
        print(" The SHELL File template has been generated ：%s"%shell_file)
        
    def write_file_from_template(self,template_path, output_name, template_variables, output_directory):
        template_read = open(template_path).read()
        template = Template(template_read)
        rendered = template.render(template_variables)
        output_path = os.path.join(output_directory, output_name)
        output_file = open(output_path, 'w+')
        output_file.write(rendered)
        output_file.close()
        print('Created file at  %s' % output_path)
        return output_path
        
    def check_python_file(self,path,dwd_db,dwd_table,ods_db,ods_table,colums,partition,source_table):
        template_file = '/home/airflow/airflow/sources/tickrs/sqoop/script/template.py'
        
        db_name = source_table.split('.')[0]
        tb_name = source_table.split('.')[1]
            
        file_name = dwd_table+'.py'
        python_file = path +'/'+file_name
        
        if os.path.exists(python_file) == True and os.path.getsize(python_file) > 0:
            print("Query File already exists,Please delete it after confirming!: %s" %python_file)
        
        output_path = self.write_file_from_template(
            template_path=template_file,
            output_name=file_name,
            output_directory=path,
            template_variables={
                 'curtime':datetime.datetime.now()
                ,'dwd_db':dwd_db
                ,'dwd_table':dwd_table
                ,'ods_db':ods_db
                ,'ods_table': ods_table
                ,'colums':",\n            ".join([ item.lower() for item in colums[1]])
                ,'source_sys_ident':db_name
                ,'source_inst':db_name
                ,'source_eng_tab_name':tb_name
                ,'partition': ","+partition  if partition !='' else partition }
       )

        return python_file
        #aprint("The PYTHON File template has been generated ：%s"%output_path)
        
    
        

    
    def executeHiveSql(self,sql_text,flag):
        #sql_text = open(sqlfile, 'r')
        f =  True if flag.lower() == 'yes' or flag.lower() == 'y' else False
        con = hive.Connection(
            host="172.33.69.18",
            port=10000,
            username='hadoop',
            auth='NOSASL'
        )
        cursor = con.cursor()
        if f:
            cursor.execute(sql_text)
        else:
            sys.exit(0)
       # 关闭连接 释放资源
        cursor.close()
        con.close()
        print("===============SQL文件执行完成！================")
       
    

    def insertAirflowCtx(self,filename,table,keyword,str):
        files = open(filename,"r")
        ctx = files.read()
        post = ctx.find(keyword)
        index = ctx.find(table)
        if index == -1:
            post = ctx.find(keyword)
            if post != -1:
                ctx = ctx[:post+len(keyword)]+'\n'+str+ctx[post+len(keyword):]
                files = open(filename,'w')
                files.write(ctx)
        else:
            print("airflow JOB已存在，请检查对应文件！")
            sys.exit(0)
        files.close()
 


    def redFile(self,filename):
        with open(filename,'r',encoding='utf-8') as f:
            lines =f.readlines()
            for line in lines:
                print(line)
        f.close()
          
        


        
        


if __name__ == '__main__':
    
    source_connect = input("请输入需要同步的业务库连接名:")
    print(source_connect)
    source_table = input("请输入需要同步的业务库表名:<库名.表名>")
    print(source_table)
    ods_table = input("请输入ODS层表名:<库名.表名>")
    ods_db=ods_table.split('.')[0]
    ods_tb=ods_table.split('.')[1]
    print("库名:%s表名：%s"%(ods_db,ods_tb))
    dwd_table = input("请输入DWD层表名:<库名.表名>")
    dwd_db=dwd_table.split('.')[0]
    dwd_tb=dwd_table.split('.')[1]
    print("库名:%s 表名：%s"%(dwd_db,dwd_tb))
    dwd_partition = input("请输入DWD层表分区字段:<若需对字段处理直接写处理后的字段>")
    if dwd_partition:
        print("分区字段为:%s"%(dwd_partition))
    else:
        print("无分区字段,为全量表")


    
    
    sqoop = SPBase(name=source_connect)
   
    data = sqoop.get_colums(source_table)
    
    py_path='/home/airflow/airflow/sources/tickrs/sqoop/python'
    sql_path='/home/airflow/airflow/sources/tickrs/sqoop/sql'
    ddl_path='/home/airflow/airflow/sources/tickrs/sqoop/ddl'
    sh_path='/home/airflow/airflow/sources/tickrs/sqoop/shell'
    ods_s3_path='s3://tickrs-hs-onedata-feature/batch/tickrs_ods'
    dwd_s3_path='s3://tickrs-hs-onedata-feature/batch/dwd'
    scrpit_s3_path='s3://tickrs-hs-onedata-feature/script/dwd/'
    aiflow_file='/home/airflow/airflow/dags/tickrs_aws/feature/feature_tickrs_ods_dwd.py'
    keyword='#==============================END==============================#'
    strCtx=",'{}':'{}'".format(ods_tb,dwd_tb)
    
    # 生成查询SQL文件
    print("===============生成查询SQL文件===========================")
    sql_file = sqoop.check_sql_file(sql_path,source_table,ods_tb,data)
    time.sleep(2) 
    
    # 生成SQOOP执行SHELL文件
    print("===============生成执行SHELL文件===========================")
    shell_file = sqoop.check_shell_file(sh_path,ods_db,ods_tb,data[0],sql_file,source_connect)
    time.sleep(2)
    
   # 生成ODS建表SQL
    print("===============生成ODS建表DDL文件===========================")
    ods_ddl = sqoop.get_ods_table(source_table,ods_db,ods_tb,ddl_path,ods_s3_path,data[2])
    time.sleep(2)
    
    # 生成DWD建表SQL
    print("===============生成DWD建表DDL文件===========================")
    dwd_ddl = sqoop.get_dwd_table(source_table,dwd_db,dwd_tb,ddl_path,dwd_s3_path,data[2])
    time.sleep(2)
    
    # 生成DWD加载PYTHON脚本
    print("===============生成DWD加载PYTHON文件===========================")
    py_script = sqoop.check_python_file(py_path,dwd_db,dwd_tb,ods_db,ods_tb,data,dwd_partition,source_table)
    
    print("the template is completed!")
    
    input01 = input("是否执行ODS建表DDL<Yes/No>:")
    if input01:
        print(ods_ddl)
        sqoop.executeHiveSql(ods_ddl,input01)
    else:
        print("跳过。。。")
    input02 = input("是否执行DWD建表DDL<Yes/No>:")
    if input02:
        print(dwd_ddl)
        sqoop.executeHiveSql(dwd_ddl,input02)
    else:
        print("跳过。。。")
    input04 = input("是否上传脚本至S3<Yes/No>:")
    if input04.lower() == 'yes' or input04.lower() == 'y':
        import subprocess
  #      child = subprocess.Popen(f'aws s3 cp {py_script} {scrpit_s3_path} ',shell=True)
        os.system(f"aws s3 cp {py_script} {scrpit_s3_path}")

    else:
        print("跳过。。。")
    input03 = input("是否自动生成AIFLOW任务<Yes/No>:")
    if input03.lower() == 'yes' or input03.lower() == 'y':
        sqoop.insertAirflowCtx(aiflow_file,dwd_tb,keyword,strCtx)
    else:
        print("跳过。。。")
    
    
    
    




        
        
   

    #sqoop.createTbale(ddl)

